/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.spanner.kafka.internal;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.errors.InterruptException;

/** Mock consumer that, like KafkaConsumer, throws InterruptException from network calls on an interrupted thread. */
final class InterruptSensitiveConsumer<K, V> {

    final Consumer<K, V> consumer;
    final CountDownLatch polled = new CountDownLatch(1);
    final AtomicInteger closeCalls = new AtomicInteger();
    final AtomicInteger cleanCloses = new AtomicInteger();
    // How long close() takes; an interrupt during it fails the close, as with the real client.
    volatile long closeMillis;

    @SuppressWarnings({ "unchecked", "deprecation" })
    InterruptSensitiveConsumer() {
        consumer = mock(Consumer.class);
        when(consumer.poll(any(Duration.class))).thenAnswer(invocation -> {
            polled.countDown();
            throwIfInterrupted();
            sleepInterruptibly(5);
            return ConsumerRecords.empty();
        });
        doAnswer(invocation -> {
            throwIfInterrupted();
            return null;
        }).when(consumer).unsubscribe();
        doAnswer(invocation -> {
            closeCalls.incrementAndGet();
            throwIfInterrupted();
            sleepInterruptibly(closeMillis);
            cleanCloses.incrementAndGet();
            return null;
        }).when(consumer).close(any(Duration.class));
        doAnswer(invocation -> {
            closeCalls.incrementAndGet();
            throwIfInterrupted();
            sleepInterruptibly(closeMillis);
            cleanCloses.incrementAndGet();
            return null;
        }).when(consumer).close();
    }

    private static void throwIfInterrupted() {
        if (Thread.interrupted()) {
            throw new InterruptException(new InterruptedException());
        }
    }

    private static void sleepInterruptibly(long millis) {
        try {
            Thread.sleep(millis);
        }
        catch (InterruptedException e) {
            throw new InterruptException(e);
        }
    }

    static long liveThreads(String name) {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.isAlive() && name.equals(t.getName()))
                .count();
    }
}
