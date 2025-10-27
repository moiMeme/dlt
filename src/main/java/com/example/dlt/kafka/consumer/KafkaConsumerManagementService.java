package com.example.dlt.kafka.consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Service;

import java.util.Collection;
import java.util.Collections;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Service for managing Kafka consumer groups with pause/resume capabilities.
 *
 * This service uses Spring Kafka's KafkaListenerEndpointRegistry to control
 * the lifecycle of @KafkaListener consumers dynamically at runtime.
 *
 * Features:
 * - Pause consumption by listener ID (consumer group)
 * - Resume consumption by listener ID (consumer group)
 * - Toggle consumption state (pause if running, resume if paused)
 * - Check if a consumer is currently running or paused
 * - List all registered consumer listener IDs
 *
 * @author DLT Team
 * @version 1.0.0
 */
@Service
public class KafkaConsumerManagementService {

    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumerManagementService.class);

    private final KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;

    public KafkaConsumerManagementService(KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry) {
        this.kafkaListenerEndpointRegistry = kafkaListenerEndpointRegistry;
    }

    /**
     * Pauses a Kafka consumer identified by its listener ID.
     *
     * When paused, the consumer will stop fetching new messages from Kafka topics
     * but will remain connected. The consumer can be resumed later without losing
     * its position in the topic.
     *
     * @param listenerId the ID of the @KafkaListener to pause (typically the groupId)
     * @return true if the consumer was successfully paused, false otherwise
     */
    public boolean pauseConsumer(String listenerId) {
        try {
            MessageListenerContainer listenerContainer = kafkaListenerEndpointRegistry
                    .getListenerContainer(listenerId);

            if (listenerContainer == null) {
                logger.warn("Failed to pause consumer: Listener container not found for ID '{}'", listenerId);
                return false;
            }

            if (!listenerContainer.isRunning()) {
                logger.warn("Failed to pause consumer: Listener '{}' is not running", listenerId);
                return false;
            }

            listenerContainer.pause();
            logger.info("Successfully paused Kafka consumer with listener ID '{}'", listenerId);
            return true;

        } catch (Exception e) {
            logger.warn("Failed to pause consumer with listener ID '{}': {}", listenerId, e.getMessage(), e);
            return false;
        }
    }

    /**
     * Resumes a previously paused Kafka consumer identified by its listener ID.
     *
     * The consumer will resume fetching messages from where it left off.
     *
     * @param listenerId the ID of the @KafkaListener to resume
     * @return true if the consumer was successfully resumed, false otherwise
     */
    public boolean resumeConsumer(String listenerId) {
        try {
            MessageListenerContainer listenerContainer = kafkaListenerEndpointRegistry
                    .getListenerContainer(listenerId);

            if (listenerContainer == null) {
                logger.warn("Failed to resume consumer: Listener container not found for ID '{}'", listenerId);
                return false;
            }

            if (!listenerContainer.isRunning()) {
                logger.warn("Failed to resume consumer: Listener '{}' is not running", listenerId);
                return false;
            }

            listenerContainer.resume();
            logger.info("Successfully resumed Kafka consumer with listener ID '{}'", listenerId);
            return true;

        } catch (Exception e) {
            logger.warn("Failed to resume consumer with listener ID '{}': {}", listenerId, e.getMessage(), e);
            return false;
        }
    }

    /**
     * Toggles the state of a Kafka consumer (pauses if running, resumes if paused).
     *
     * This is a convenience method that checks the current state and performs
     * the opposite action.
     *
     * @param listenerId the ID of the @KafkaListener to toggle
     * @return true if the toggle operation was successful, false otherwise
     */
    public boolean toggleConsumer(String listenerId) {
        try {
            MessageListenerContainer listenerContainer = kafkaListenerEndpointRegistry
                    .getListenerContainer(listenerId);

            if (listenerContainer == null) {
                logger.warn("Failed to toggle consumer: Listener container not found for ID '{}'", listenerId);
                return false;
            }

            if (!listenerContainer.isRunning()) {
                logger.warn("Failed to toggle consumer: Listener '{}' is not running", listenerId);
                return false;
            }

            if (listenerContainer.isContainerPaused()) {
                listenerContainer.resume();
                logger.info("Toggled: Resumed Kafka consumer with listener ID '{}'", listenerId);
            } else {
                listenerContainer.pause();
                logger.info("Toggled: Paused Kafka consumer with listener ID '{}'", listenerId);
            }
            return true;

        } catch (Exception e) {
            logger.warn("Failed to toggle consumer with listener ID '{}': {}", listenerId, e.getMessage(), e);
            return false;
        }
    }

    /**
     * Pauses all registered Kafka consumers.
     *
     * @return true if all consumers were successfully paused, false if any failed
     */
    public boolean pauseAllConsumers() {
        Collection<String> listenerIds = getAllListenerIds();

        if (listenerIds.isEmpty()) {
            logger.warn("No Kafka listeners found to pause");
            return false;
        }

        boolean allSuccess = true;
        for (String listenerId : listenerIds) {
            if (!pauseConsumer(listenerId)) {
                allSuccess = false;
            }
        }

        if (allSuccess) {
            logger.info("Successfully paused all Kafka consumers");
        } else {
            logger.warn("Failed to pause some Kafka consumers");
        }

        return allSuccess;
    }

    /**
     * Resumes all registered Kafka consumers.
     *
     * @return true if all consumers were successfully resumed, false if any failed
     */
    public boolean resumeAllConsumers() {
        Collection<String> listenerIds = getAllListenerIds();

        if (listenerIds.isEmpty()) {
            logger.warn("No Kafka listeners found to resume");
            return false;
        }

        boolean allSuccess = true;
        for (String listenerId : listenerIds) {
            if (!resumeConsumer(listenerId)) {
                allSuccess = false;
            }
        }

        if (allSuccess) {
            logger.info("Successfully resumed all Kafka consumers");
        } else {
            logger.warn("Failed to resume some Kafka consumers");
        }

        return allSuccess;
    }

    /**
     * Checks if a specific Kafka consumer is currently paused.
     *
     * @param listenerId the ID of the @KafkaListener to check
     * @return true if the consumer is paused, false otherwise
     */
    public boolean isConsumerPaused(String listenerId) {
        try {
            MessageListenerContainer listenerContainer = kafkaListenerEndpointRegistry
                    .getListenerContainer(listenerId);

            if (listenerContainer == null) {
                logger.warn("Listener container not found for ID '{}'", listenerId);
                return false;
            }

            return listenerContainer.isContainerPaused();

        } catch (Exception e) {
            logger.warn("Failed to check pause status for listener ID '{}': {}", listenerId, e.getMessage(), e);
            return false;
        }
    }

    /**
     * Checks if a specific Kafka consumer is currently running.
     *
     * @param listenerId the ID of the @KafkaListener to check
     * @return true if the consumer is running, false otherwise
     */
    public boolean isConsumerRunning(String listenerId) {
        try {
            MessageListenerContainer listenerContainer = kafkaListenerEndpointRegistry
                    .getListenerContainer(listenerId);

            if (listenerContainer == null) {
                logger.warn("Listener container not found for ID '{}'", listenerId);
                return false;
            }

            return listenerContainer.isRunning();

        } catch (Exception e) {
            logger.warn("Failed to check running status for listener ID '{}': {}", listenerId, e.getMessage(), e);
            return false;
        }
    }

    /**
     * Gets all registered Kafka listener IDs.
     *
     * @return a set of all registered listener IDs (consumer groups)
     */
    public Set<String> getAllListenerIds() {
        try {
            Collection<MessageListenerContainer> containers = kafkaListenerEndpointRegistry
                    .getAllListenerContainers();

            return containers.stream()
                    .map(MessageListenerContainer::getListenerId)
                    .collect(Collectors.toSet());

        } catch (Exception e) {
            logger.warn("Failed to retrieve listener IDs: {}", e.getMessage(), e);
            return Collections.emptySet();
        }
    }

    /**
     * Stops a Kafka consumer completely (different from pause).
     *
     * When stopped, the consumer disconnects from Kafka and must be restarted
     * to resume consumption. Use pause/resume for temporary suspension.
     *
     * @param listenerId the ID of the @KafkaListener to stop
     * @return true if the consumer was successfully stopped, false otherwise
     */
    public boolean stopConsumer(String listenerId) {
        try {
            MessageListenerContainer listenerContainer = kafkaListenerEndpointRegistry
                    .getListenerContainer(listenerId);

            if (listenerContainer == null) {
                logger.warn("Failed to stop consumer: Listener container not found for ID '{}'", listenerId);
                return false;
            }

            listenerContainer.stop();
            logger.info("Successfully stopped Kafka consumer with listener ID '{}'", listenerId);
            return true;

        } catch (Exception e) {
            logger.warn("Failed to stop consumer with listener ID '{}': {}", listenerId, e.getMessage(), e);
            return false;
        }
    }

    /**
     * Starts a previously stopped Kafka consumer.
     *
     * @param listenerId the ID of the @KafkaListener to start
     * @return true if the consumer was successfully started, false otherwise
     */
    public boolean startConsumer(String listenerId) {
        try {
            MessageListenerContainer listenerContainer = kafkaListenerEndpointRegistry
                    .getListenerContainer(listenerId);

            if (listenerContainer == null) {
                logger.warn("Failed to start consumer: Listener container not found for ID '{}'", listenerId);
                return false;
            }

            listenerContainer.start();
            logger.info("Successfully started Kafka consumer with listener ID '{}'", listenerId);
            return true;

        } catch (Exception e) {
            logger.warn("Failed to start consumer with listener ID '{}': {}", listenerId, e.getMessage(), e);
            return false;
        }
    }

    /**
     * Gets detailed statistics about a specific consumer.
     *
     * @param listenerId the ID of the @KafkaListener
     * @return a string with consumer statistics, or an error message if not found
     */
    public String getConsumerStats(String listenerId) {
        try {
            MessageListenerContainer listenerContainer = kafkaListenerEndpointRegistry
                    .getListenerContainer(listenerId);

            if (listenerContainer == null) {
                return String.format("Listener container not found for ID '%s'", listenerId);
            }

            return String.format(
                "Listener ID: %s%n" +
                "Running: %s%n" +
                "Paused: %s%n" +
                "Group ID: %s%n" +
                "Container Type: %s",
                listenerContainer.getListenerId(),
                listenerContainer.isRunning(),
                listenerContainer.isContainerPaused(),
                listenerContainer.getGroupId(),
                listenerContainer.getClass().getSimpleName()
            );

        } catch (Exception e) {
            logger.warn("Failed to get stats for listener ID '{}': {}", listenerId, e.getMessage(), e);
            return String.format("Failed to retrieve stats: %s", e.getMessage());
        }
    }
}
