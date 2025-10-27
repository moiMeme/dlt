package com.example.dlt.kafka.consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Sample Kafka consumer demonstrating @KafkaListener usage with the
 * KafkaConsumerManagementService.
 *
 * This class shows multiple consumer groups that can be independently
 * paused and resumed using the management service.
 *
 * Usage with KafkaConsumerManagementService:
 * - To pause:  kafkaConsumerManagementService.pauseConsumer("group-1")
 * - To resume: kafkaConsumerManagementService.resumeConsumer("group-1")
 * - To toggle: kafkaConsumerManagementService.toggleConsumer("group-1")
 *
 * @author DLT Team
 */
@Component
public class SampleKafkaConsumer {

    private static final Logger logger = LoggerFactory.getLogger(SampleKafkaConsumer.class);

    /**
     * Consumer for group-1 listening to topic-1.
     *
     * This consumer can be controlled using the listener ID "group-1"
     * in the KafkaConsumerManagementService.
     */
    @KafkaListener(
        id = "group-1",
        topics = "${dlt.kafka.topics[0]:topic-1}",
        groupId = "group-1",
        containerFactory = "kafkaListenerContainerFactory",
        autoStartup = "true"
    )
    public void consumeFromGroup1(
            @Payload String message,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {

        logger.info("[GROUP-1] Received message from topic '{}', partition {}, offset {}: {}",
                topic, partition, offset, message);

        // Process the message here
        processMessage(message);
    }

    /**
     * Consumer for group-2 listening to topic-2.
     *
     * This consumer can be controlled using the listener ID "group-2"
     * in the KafkaConsumerManagementService.
     */
    @KafkaListener(
        id = "group-2",
        topics = "${dlt.kafka.topics[1]:topic-2}",
        groupId = "group-2",
        containerFactory = "kafkaListenerContainerFactory",
        autoStartup = "true"
    )
    public void consumeFromGroup2(
            @Payload String message,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {

        logger.info("[GROUP-2] Received message from topic '{}', partition {}, offset {}: {}",
                topic, partition, offset, message);

        // Process the message here
        processMessage(message);
    }

    /**
     * Consumer listening to multiple topics with pattern matching.
     *
     * This demonstrates a consumer that listens to all topics matching
     * a specific pattern. Can be controlled using listener ID "pattern-group".
     */
    @KafkaListener(
        id = "pattern-group",
        topicPattern = "topic-.*",
        groupId = "pattern-group",
        containerFactory = "kafkaListenerContainerFactory",
        autoStartup = "true"
    )
    public void consumeFromPattern(
            @Payload String message,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {

        logger.info("[PATTERN-GROUP] Received message from topic '{}', partition {}, offset {}: {}",
                topic, partition, offset, message);

        // Process the message here
        processMessage(message);
    }

    /**
     * Processes the received message.
     *
     * Add your business logic here.
     */
    private void processMessage(String message) {
        // Example processing logic
        try {
            // Simulate some processing
            logger.debug("Processing message: {}", message);

            // Your business logic goes here
            // For example: save to database, trigger workflows, etc.

        } catch (Exception e) {
            logger.error("Error processing message: {}", message, e);
            // Handle error appropriately (DLQ, retry, etc.)
        }
    }
}
