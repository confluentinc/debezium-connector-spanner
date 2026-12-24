/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.spanner.kafka.internal;

import static org.slf4j.LoggerFactory.getLogger;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.stream.Collectors;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;

import com.google.common.util.concurrent.Uninterruptibles;

import io.debezium.connector.spanner.SpannerConnectorTask;
import io.debezium.connector.spanner.exception.SpannerConnectorException;
import io.debezium.connector.spanner.kafka.internal.model.RebalanceEventMetadata;
import io.debezium.connector.spanner.task.utils.ResettableDelayedAction;
import io.debezium.function.BlockingConsumer;

/**
 * Listens for Rebalance Event from the Rebalance-topic,
 * propagates information about it: Member ID, Generation ID,
 * is current task a Leader or not
 * further for processing
 */
public class RebalancingEventListener {

    private static final Logger LOGGER = getLogger(RebalancingEventListener.class);

    // Keeps shutdown() short. If the broker is too slow to take the close, the member drops out after session.timeout.ms instead.
    private static final Duration CONSUMER_CLOSE_TIMEOUT = Duration.ofSeconds(5);

    private final String consumerGroup;
    private final String topic;
    private final Duration pollDuration;
    private final Duration commitOffsetsTimeout;
    private final long commitOffsetsInterval;
    private final RebalancingConsumerFactory<?, ?> consumerFactory;
    private final java.util.function.Consumer<RuntimeException> errorHandler;
    private volatile Consumer<?, ?> consumer;

    private volatile Thread thread;
    private volatile boolean stopping;
    private final Object stopLock = new Object();
    private boolean closing; // guarded by stopLock

    private volatile BlockingConsumer<RebalanceEventMetadata> rebalancingAction;

    private final ResettableDelayedAction resettableDelayedAction;

    private volatile RebalanceEventMetadata lastRebalanceEventMetadata;

    private final SpannerConnectorTask task;

    public RebalancingEventListener(SpannerConnectorTask task, String consumerGroup, String topic,
                                    Duration rebalancingTaskWaitingTimeout,
                                    RebalancingConsumerFactory<?, ?> consumerFactory,
                                    java.util.function.Consumer<RuntimeException> errorHandler) {
        this.task = task;
        this.consumerGroup = consumerGroup;
        this.topic = topic;
        this.pollDuration = Duration.ofMillis(consumerFactory.getConfig().rebalancingPollDuration());
        this.commitOffsetsTimeout = Duration.ofMillis(consumerFactory.getConfig().rebalancingCommitOffsetsTimeout());
        this.commitOffsetsInterval = consumerFactory.getConfig().rebalancingCommitOffsetsInterval();
        this.consumerFactory = consumerFactory;
        this.errorHandler = errorHandler;
        this.resettableDelayedAction = new ResettableDelayedAction("rebalance-delayed-action", rebalancingTaskWaitingTimeout);
    }

    public void listen(BlockingConsumer<RebalanceEventMetadata> action) {
        this.rebalancingAction = action;
        this.consumer = consumerFactory.createSubscribeConsumer(consumerGroup, topic, new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                // not used
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                ConsumerGroupMetadata meta = consumer.groupMetadata();
                LOGGER.info("Task {} - Rebalance happened, consumer ID {}, partitions {}", task.getTaskUid(), meta.memberId(),
                        partitions.stream().map(partition -> partition.partition()).collect(Collectors.toList()));

                lastRebalanceEventMetadata = new RebalanceEventMetadata(meta.memberId(), meta.generationId(), isLeader(partitions));

                LOGGER.info("Task {} - Rebalance: Waiting for other tasks to connect", task.getTaskUid());
                resettableDelayedAction.set(() -> {
                    LOGGER.info("Task {} -Rebalance finished with consumer Id {}", task.getTaskUid(), meta.memberId());

                    try {
                        rebalancingAction.accept(lastRebalanceEventMetadata);
                    }
                    catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    }
                    catch (Exception e) {
                        LOGGER.error("Task {} - rebalance error with consumer ID {}", task.getTaskUid(), meta.memberId());
                    }
                });
            }

            @Override
            public void onPartitionsLost(Collection<TopicPartition> partitions) {
                // not used
            }
        });

        final Consumer<?, ?> listenerConsumer = this.consumer;
        thread = new Thread(() -> {
            try {
                long commitOffsetStart = System.currentTimeMillis();
                Instant lastUpdatedTime = Instant.now();
                while (!stopping && !Thread.currentThread().isInterrupted()) {
                    try {
                        consumer.poll(pollDuration);

                        if (commitOffsetStart + commitOffsetsInterval < System.currentTimeMillis()) {
                            consumer.commitSync(commitOffsetsTimeout);
                            commitOffsetStart = System.currentTimeMillis();
                        }
                        if (Instant.now().isAfter(lastUpdatedTime.plus(Duration.ofSeconds(600)))) {
                            LOGGER.info(
                                    "Task Uid {} is still listening to RebalanceEventListener",
                                    this.task.getTaskUid());
                            lastUpdatedTime = Instant.now();
                        }
                    }
                    catch (org.apache.kafka.common.errors.InterruptException e) {
                        LOGGER.error("Task Uid {} caught exception when interrupting RebalancingEventListener", task, e);
                        Thread.currentThread().interrupt();
                        return;
                    }
                }

            }
            finally {
                closeConsumer(listenerConsumer);
                // After shutdown() this is a normal stop, not a failure.
                if (!stopping) {
                    LOGGER.info("Task {} - lost connectivity to rebalance topic", task.getTaskUid());
                    errorHandler.accept(new SpannerConnectorException("Error during poll from the Rebalance Topic"));
                }
            }
        }, "SpannerConnector-RebalancingEventListener");

        thread.setUncaughtExceptionHandler((t, ex) -> {
            if (!stopping) {
                errorHandler.accept(new SpannerConnectorException("Error during poll from the Rebalance Topic", ex));
            }
        });
        LOGGER.info("Task {} - starting rebalancing event listener", task.getTaskUid());
        thread.start();
    }

    private boolean isLeader(Collection<TopicPartition> partitions) {
        return partitions.stream().anyMatch(x -> x.partition() == 0);
    }

    // close() also leaves the group, so no unsubscribe() first.
    @SuppressWarnings("deprecation") // close(CloseOptions) needs kafka-clients 4.1+, and the worker provides the client
    private void closeConsumer(Consumer<?, ?> consumerToClose) {
        // An interrupt makes close() fail before it leaves the group. Clear any that already landed;
        // once closing is set, shutdown() won't send another.
        synchronized (stopLock) {
            closing = true;
            Thread.interrupted();
        }
        try {
            LOGGER.info("Task {} - closing rebalance handling consumer", task.getTaskUid());
            consumerToClose.close(CONSUMER_CLOSE_TIMEOUT);
            LOGGER.info("Task {} - finished closing rebalance handling consumer", task.getTaskUid());
        }
        catch (Exception e) {
            LOGGER.warn("Task {} - exception while closing rebalance handling consumer", task.getTaskUid(), e);
        }
    }

    public void shutdown() {
        LOGGER.info("Task {} - shutting down rebalancing event listener", task.getTaskUid());
        this.resettableDelayedAction.clear();

        final Thread listenerThread = this.thread;
        if (listenerThread == null) {
            return;
        }

        synchronized (stopLock) {
            stopping = true;
            if (!closing) {
                listenerThread.interrupt();
            }
        }
        // doStop() often gets here already interrupted, and a plain join() would return at once.
        Uninterruptibles.joinUninterruptibly(listenerThread, pollDuration.plus(CONSUMER_CLOSE_TIMEOUT).plusSeconds(5));

        if (listenerThread.isAlive()) {
            LOGGER.warn("Task {} - rebalancing event listener did not stop in time", task.getTaskUid());
            return;
        }
        // A poll during the wait may have scheduled a new rebalance action.
        this.resettableDelayedAction.clear();
        LOGGER.info("Task {} - finished shutting down rebalancing event listener", task.getTaskUid());
        this.thread = null;
    }

}