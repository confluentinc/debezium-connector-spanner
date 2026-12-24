/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.spanner.kafka.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InterruptException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.connector.spanner.SpannerConnectorConfig;

class TaskSyncEventListenerTest {

    private static final String THREAD_NAME = "SpannerConnector-TaskSyncEventListener";
    private static final String TOPIC = "sync-topic";
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);

    private final List<RuntimeException> errors = new CopyOnWriteArrayList<>();

    private Set<Thread> threadsBefore;

    @BeforeEach
    void snapshotThreads() {
        threadsBefore = InterruptSensitiveConsumer.liveThreads(THREAD_NAME);
    }

    @AfterEach
    void clearInterruptFlag() {
        Thread.interrupted();
    }

    // Ignores listener threads left over from other tests in the same fork.
    private Set<Thread> newListenerThreads() {
        Set<Thread> threads = InterruptSensitiveConsumer.liveThreads(THREAD_NAME);
        threads.removeAll(threadsBefore);
        return threads;
    }

    @Test
    void shutdownClosesTheConsumerCleanly() throws InterruptedException {
        InterruptSensitiveConsumer<String, byte[]> fake = new InterruptSensitiveConsumer<>();
        offsets(fake, 0L, 0L);
        TaskSyncEventListener listener = newListener(fake);

        fake.closeMillis = 300;
        listener.start();
        assertThat(fake.polled.await(5, TimeUnit.SECONDS)).isTrue();

        listener.shutdown();

        assertThat(fake.cleanCloses).hasValue(1);
        assertThat(newListenerThreads()).isEmpty();
        assertThat(errors).isEmpty();
    }

    // With a poll that returns at once, the listener can see stopping and start closing before the interrupt lands.
    @Test
    void shutdownNeverInterruptsClose() throws InterruptedException {
        for (int i = 0; i < 500; i++) {
            InterruptSensitiveConsumer<String, byte[]> fake = new InterruptSensitiveConsumer<>();
            fake.pollMillis = 0;
            fake.closeMillis = 1;
            offsets(fake, 0L, 0L);
            TaskSyncEventListener listener = newListener(fake);
            listener.start();
            assertThat(fake.polled.await(5, TimeUnit.SECONDS)).isTrue();

            listener.shutdown();

            assertThat(fake.cleanCloses).as("shutdown %d", i).hasValue(1);
        }
        assertThat(errors).isEmpty();
    }

    @Test
    void shutdownWaitsEvenWhenTheCallerIsInterrupted() throws InterruptedException {
        InterruptSensitiveConsumer<String, byte[]> fake = new InterruptSensitiveConsumer<>();
        offsets(fake, 0L, 0L);
        TaskSyncEventListener listener = newListener(fake);
        fake.closeMillis = 300;
        listener.start();
        assertThat(fake.polled.await(5, TimeUnit.SECONDS)).isTrue();

        Thread.currentThread().interrupt();
        listener.shutdown();

        assertThat(newListenerThreads()).isEmpty();
        assertThat(fake.cleanCloses).hasValue(1);
        assertThat(Thread.interrupted()).isTrue();
    }

    @Test
    void shutdownStopsTheListenerEvenIfTheInterruptIsSwallowed() throws InterruptedException {
        InterruptSensitiveConsumer<String, byte[]> fake = new InterruptSensitiveConsumer<>();
        offsets(fake, 0L, 0L);
        // Like TaskSyncPublisher used to: a call on the listener thread eats the interrupt.
        when(fake.consumer.poll(any(Duration.class))).thenAnswer(invocation -> {
            fake.polled.countDown();
            try {
                Thread.sleep(5);
            }
            catch (InterruptedException ignored) {
            }
            return ConsumerRecords.empty();
        });
        TaskSyncEventListener listener = newListener(fake);
        listener.start();
        assertThat(fake.polled.await(5, TimeUnit.SECONDS)).isTrue();

        listener.shutdown();

        assertThat(newListenerThreads()).isEmpty();
        assertThat(fake.cleanCloses).hasValue(1);
    }

    @Test
    void seekBackFailureClosesTheConsumerAndStartsNoThread() throws InterruptedException {
        InterruptSensitiveConsumer<String, byte[]> fake = new InterruptSensitiveConsumer<>();
        offsets(fake, 0L, 5L);
        when(fake.consumer.poll(any(Duration.class))).thenThrow(new KafkaException("poll failed"));
        TaskSyncEventListener listener = newListener(fake);

        listener.start();

        assertThat(fake.cleanCloses).hasValue(1);
        assertThat(errors).anySatisfy(e -> assertThat(e).hasMessage("Error during seek back the Sync Topic"));
        assertThat(newListenerThreads()).isEmpty();
        listener.shutdown();
    }

    @Test
    void interruptDuringSeekBackClosesTheConsumerAndPropagates() {
        InterruptSensitiveConsumer<String, byte[]> fake = new InterruptSensitiveConsumer<>();
        offsets(fake, 0L, 5L);
        when(fake.consumer.poll(any(Duration.class))).thenAnswer(invocation -> {
            throw new InterruptException(new InterruptedException());
        });
        TaskSyncEventListener listener = newListener(fake);

        assertThatThrownBy(listener::start).isInstanceOf(InterruptedException.class);

        assertThat(fake.cleanCloses).hasValue(1);
        assertThat(errors).isEmpty();
        assertThat(newListenerThreads()).isEmpty();
    }

    @Test
    void pollFailureIsReportedOnceAfterTheConsumerCloses() throws InterruptedException {
        InterruptSensitiveConsumer<String, byte[]> fake = new InterruptSensitiveConsumer<>();
        offsets(fake, 0L, 0L);
        when(fake.consumer.poll(any(Duration.class))).thenThrow(new KafkaException("poll failed"));
        AtomicInteger closesAtReport = new AtomicInteger(-1);
        TaskSyncEventListener listener = newListener(fake, error -> {
            closesAtReport.set(fake.cleanCloses.get());
            errors.add(error);
        });

        listener.start();
        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
            while (!newListenerThreads().isEmpty()) {
                Thread.sleep(10);
            }
        });

        assertThat(errors).singleElement().satisfies(e -> {
            assertThat(e).hasMessage("Error during poll from the Sync Topic");
            assertThat(e).hasCauseInstanceOf(KafkaException.class);
        });
        assertThat(closesAtReport).hasValue(1);
        listener.shutdown();
    }

    @Test
    void offsetLookupFailureClosesTheConsumerAndPropagates() {
        InterruptSensitiveConsumer<String, byte[]> fake = new InterruptSensitiveConsumer<>();
        when(fake.consumer.endOffsets(anyCollection())).thenThrow(new KafkaException("offsets failed"));
        TaskSyncEventListener listener = newListener(fake);

        assertThatThrownBy(listener::start).isInstanceOf(KafkaException.class).hasMessage("offsets failed");

        assertThat(fake.cleanCloses).hasValue(1);
        assertThat(newListenerThreads()).isEmpty();
        listener.shutdown();
    }

    // Same shape as SpannerConnector.onError, the scaler's error handler.
    @Test
    void errorHandlerThatShutsDownTheListenerDoesNotHang() throws InterruptedException {
        InterruptSensitiveConsumer<String, byte[]> fake = new InterruptSensitiveConsumer<>();
        offsets(fake, 0L, 0L);
        when(fake.consumer.poll(any(Duration.class))).thenThrow(new KafkaException("poll failed"));
        AtomicReference<TaskSyncEventListener> listenerRef = new AtomicReference<>();
        TaskSyncEventListener listener = newListener(fake, error -> {
            errors.add(error);
            listenerRef.get().shutdown();
            throw error;
        });
        listenerRef.set(listener);

        listener.start();

        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
            while (!newListenerThreads().isEmpty()) {
                Thread.sleep(10);
            }
        });
        assertThat(fake.cleanCloses).hasValue(1);
        assertThat(errors).anySatisfy(e -> assertThat(e).hasMessage("Error during poll from the Sync Topic"));
        listener.shutdown();
    }

    private static void offsets(InterruptSensitiveConsumer<String, byte[]> fake, long begin, long end) {
        when(fake.consumer.beginningOffsets(anyCollection())).thenReturn(Map.of(PARTITION, begin));
        when(fake.consumer.endOffsets(anyCollection())).thenReturn(Map.of(PARTITION, end));
    }

    private TaskSyncEventListener newListener(InterruptSensitiveConsumer<String, byte[]> fake) {
        return newListener(fake, errors::add);
    }

    @SuppressWarnings("unchecked")
    private TaskSyncEventListener newListener(InterruptSensitiveConsumer<String, byte[]> fake, Consumer<RuntimeException> errorHandler) {
        SpannerConnectorConfig config = mock(SpannerConnectorConfig.class);
        when(config.syncPollDuration()).thenReturn(10);
        when(config.syncCommitOffsetsTimeout()).thenReturn(1000);
        when(config.syncCommitOffsetsInterval()).thenReturn(60_000);

        SyncEventConsumerFactory<String, byte[]> factory = mock(SyncEventConsumerFactory.class);
        when(factory.getConfig()).thenReturn(config);
        when(factory.isAutoCommitEnabled()).thenReturn(true);
        when(factory.createConsumer(anyString())).thenReturn(fake.consumer);

        TaskSyncEventListener listener = new TaskSyncEventListener("task-uid", TOPIC, factory, true, errorHandler);
        listener.subscribe((event, metadata) -> {
        });
        return listener;
    }
}
