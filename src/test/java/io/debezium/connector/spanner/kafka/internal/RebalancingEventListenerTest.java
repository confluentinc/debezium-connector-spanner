/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.spanner.kafka.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InterruptException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.connector.spanner.SpannerConnectorConfig;
import io.debezium.connector.spanner.SpannerConnectorTask;

class RebalancingEventListenerTest {

    private static final String THREAD_NAME = "SpannerConnector-RebalancingEventListener";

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
        InterruptSensitiveConsumer<String, String> fake = new InterruptSensitiveConsumer<>();
        RebalancingEventListener listener = newListener(fake);

        listener.listen(metadata -> {
        });
        assertThat(fake.polled.await(5, TimeUnit.SECONDS)).isTrue();

        listener.shutdown();

        assertThat(fake.closeCalls).hasValue(1);
        assertThat(fake.cleanCloses).hasValue(1);
        assertThat(newListenerThreads()).isEmpty();
        assertThat(Thread.currentThread().isInterrupted()).isFalse();
        assertThat(errors).isEmpty();
    }

    @Test
    void rebalanceSeenDuringShutdownDoesNotRunItsAction() throws InterruptedException {
        InterruptSensitiveConsumer<String, String> fake = new InterruptSensitiveConsumer<>();
        AtomicReference<ConsumerRebalanceListener> rebalanceListener = new AtomicReference<>();
        when(fake.consumer.groupMetadata()).thenReturn(new ConsumerGroupMetadata("connector"));
        when(fake.consumer.poll(any(Duration.class))).thenAnswer(invocation -> {
            fake.polled.countDown();
            try {
                Thread.sleep(5);
                return ConsumerRecords.empty();
            }
            catch (InterruptedException e) {
                // The poll that sees the interrupt also completes a rebalance.
                rebalanceListener.get().onPartitionsAssigned(List.of(new TopicPartition("rebalancing-topic", 0)));
                throw new InterruptException(e);
            }
        });
        RebalancingEventListener listener = newListener(fake, Duration.ofMillis(200), rebalanceListener);
        AtomicBoolean actionRan = new AtomicBoolean();
        listener.listen(metadata -> actionRan.set(true));
        assertThat(fake.polled.await(5, TimeUnit.SECONDS)).isTrue();

        listener.shutdown();
        Thread.sleep(500);

        assertThat(actionRan).isFalse();
    }

    // With a poll that returns at once, the listener can see stopping and start closing before the interrupt lands.
    @Test
    void shutdownNeverInterruptsClose() throws InterruptedException {
        for (int i = 0; i < 500; i++) {
            InterruptSensitiveConsumer<String, String> fake = new InterruptSensitiveConsumer<>();
            fake.pollMillis = 0;
            fake.closeMillis = 1;
            RebalancingEventListener listener = newListener(fake);
            listener.listen(metadata -> {
            });
            assertThat(fake.polled.await(5, TimeUnit.SECONDS)).isTrue();

            listener.shutdown();

            assertThat(fake.cleanCloses).as("shutdown %d", i).hasValue(1);
        }
        assertThat(errors).isEmpty();
    }

    @Test
    void shutdownWaitsEvenWhenTheCallerIsInterrupted() throws InterruptedException {
        InterruptSensitiveConsumer<String, String> fake = new InterruptSensitiveConsumer<>();
        RebalancingEventListener listener = newListener(fake);
        fake.closeMillis = 300;
        listener.listen(metadata -> {
        });
        assertThat(fake.polled.await(5, TimeUnit.SECONDS)).isTrue();

        // doStop() reaches destroy() with the flag already set by the partition thread pool.
        Thread.currentThread().interrupt();
        listener.shutdown();

        assertThat(newListenerThreads()).isEmpty();
        assertThat(fake.cleanCloses).hasValue(1);
        assertThat(Thread.interrupted()).isTrue();
    }

    @Test
    void repeatedRestartsDoNotLeakConsumers() throws InterruptedException {
        int restarts = 25;
        List<InterruptSensitiveConsumer<String, String>> fakes = new ArrayList<>();

        for (int i = 0; i < restarts; i++) {
            InterruptSensitiveConsumer<String, String> fake = new InterruptSensitiveConsumer<>();
            fakes.add(fake);
            RebalancingEventListener listener = newListener(fake);
            listener.listen(metadata -> {
            });
            assertThat(fake.polled.await(5, TimeUnit.SECONDS)).isTrue();
            listener.shutdown();
        }

        assertThat(fakes).allSatisfy(fake -> assertThat(fake.cleanCloses).hasValue(1));
        assertThat(newListenerThreads()).isEmpty();
    }

    @Test
    void shutdownWithoutListenDoesNothing() {
        InterruptSensitiveConsumer<String, String> fake = new InterruptSensitiveConsumer<>();
        RebalancingEventListener listener = newListener(fake);

        listener.shutdown();

        assertThat(fake.closeCalls).hasValue(0);
        assertThat(errors).isEmpty();
    }

    private RebalancingEventListener newListener(InterruptSensitiveConsumer<String, String> fake) {
        return newListener(fake, Duration.ofSeconds(1), new AtomicReference<>());
    }

    @SuppressWarnings("unchecked")
    private RebalancingEventListener newListener(InterruptSensitiveConsumer<String, String> fake, Duration rebalanceWait,
                                                 AtomicReference<ConsumerRebalanceListener> rebalanceListener) {
        SpannerConnectorConfig config = mock(SpannerConnectorConfig.class);
        when(config.rebalancingPollDuration()).thenReturn(10);
        when(config.rebalancingCommitOffsetsTimeout()).thenReturn(1000);
        when(config.rebalancingCommitOffsetsInterval()).thenReturn(60_000);

        RebalancingConsumerFactory<String, String> factory = mock(RebalancingConsumerFactory.class);
        when(factory.getConfig()).thenReturn(config);
        when(factory.createSubscribeConsumer(anyString(), anyString(), any())).thenAnswer(invocation -> {
            rebalanceListener.set(invocation.getArgument(2));
            return fake.consumer;
        });

        SpannerConnectorTask task = mock(SpannerConnectorTask.class);
        when(task.getTaskUid()).thenReturn("task-uid");

        return new RebalancingEventListener(task, "connector", "rebalancing-topic", rebalanceWait,
                factory, errors::add);
    }
}
