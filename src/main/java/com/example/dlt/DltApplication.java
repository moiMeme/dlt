package com.example.dlt;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

/**
 * Main application class for DLT Kafka Consumer Management Service.
 *
 * This application provides a service layer for managing Kafka consumer groups
 * with pause/resume capabilities using Spring Kafka's KafkaListenerEndpointRegistry.
 */
@SpringBootApplication
@EnableKafka
public class DltApplication {

    public static void main(String[] args) {
        SpringApplication.run(DltApplication.class, args);
    }
}
