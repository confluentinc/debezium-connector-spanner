/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.spanner.kafka.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Future;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.debezium.connector.spanner.kafka.internal.model.MessageTypeEnum;
import io.debezium.connector.spanner.task.TaskSyncContextHolder;
import io.debezium.connector.spanner.task.TaskTestHelper;

class TaskSyncPublisherTest {

    private final List<RuntimeException> errors = new CopyOnWriteArrayList<>();

    @AfterEach
    void clearInterruptFlag() {
        Thread.interrupted();
    }

    @Test
    @SuppressWarnings("unchecked")
    void interruptedSendKeepsTheInterruptFlag() throws Exception {
        Future<RecordMetadata> future = mock(Future.class);
        when(future.get()).thenThrow(new InterruptedException());
        KafkaProducer<String, byte[]> producer = mock(KafkaProducer.class);
        when(producer.send(any())).thenReturn(future);
        ProducerFactory<String, byte[]> producerFactory = mock(ProducerFactory.class);
        when(producerFactory.createProducer()).thenReturn(producer);

        TaskSyncPublisher publisher = new TaskSyncPublisher("task-uid", "sync-topic", 0, producerFactory,
                mock(TaskSyncContextHolder.class), errors::add);

        publisher.send(TaskTestHelper.createTaskSyncEvent("task-uid", "consumer-id", 1L, MessageTypeEnum.NEW_EPOCH));

        // The sync listener runs this on its own thread and stops only if the interrupt survives.
        assertThat(Thread.currentThread().isInterrupted()).isTrue();
        assertThat(errors).isEmpty();
    }
}
