# DLT Kafka Consumer Management Service

A production-ready Spring Boot 3.4.4 service for managing Kafka consumer groups with pause/resume capabilities using Spring Kafka 3.3.4 and Kafka 3.3.3.

## Features

- **Pause/Resume Consumers**: Control individual consumer groups dynamically at runtime
- **Toggle Consumption**: Automatically switch between paused and running states
- **Start/Stop Consumers**: Complete lifecycle management beyond pause/resume
- **Consumer Status Monitoring**: Check if consumers are running or paused
- **Bulk Operations**: Pause or resume all consumers at once
- **Detailed Statistics**: Get comprehensive stats about consumer state
- **Error Handling**: Robust error handling with detailed logging
- **Production-Ready**: Thread-safe, well-tested, and follows Spring Boot best practices

## Technology Stack

- **Spring Boot**: 3.4.4
- **Spring Kafka**: 3.3.4
- **Apache Kafka**: 3.3.3
- **Java**: 17
- **Build Tool**: Maven

## Project Structure

```
dlt/
├── pom.xml
├── src/
│   ├── main/
│   │   ├── java/com/example/dlt/
│   │   │   ├── DltApplication.java                              # Main application
│   │   │   └── kafka/
│   │   │       ├── config/
│   │   │       │   └── KafkaConfig.java                         # Kafka configuration
│   │   │       └── consumer/
│   │   │           ├── KafkaConsumerManagementService.java      # Main service
│   │   │           └── SampleKafkaConsumer.java                 # Sample consumers
│   │   └── resources/
│   │       └── application.yml                                  # Application config
│   └── test/
└── README.md
```

## Getting Started

### Prerequisites

- Java 17 or higher
- Apache Kafka 3.3.3 running locally or remotely
- Maven 3.6+

### Installation

1. Clone the repository:
```bash
git clone <repository-url>
cd dlt
```

2. Configure Kafka connection in `src/main/resources/application.yml`:
```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092  # Update with your Kafka broker address
```

3. Build the project:
```bash
mvn clean install
```

4. Run the application:
```bash
mvn spring-boot:run
```

## Usage

### Service API

The `KafkaConsumerManagementService` provides the following methods:

#### Pause a Consumer

```java
@Autowired
private KafkaConsumerManagementService consumerManagementService;

// Pause a specific consumer group
boolean success = consumerManagementService.pauseConsumer("group-1");
if (success) {
    logger.info("Consumer paused successfully");
} else {
    logger.warn("Failed to pause consumer");
}
```

#### Resume a Consumer

```java
// Resume a previously paused consumer
boolean success = consumerManagementService.resumeConsumer("group-1");
if (success) {
    logger.info("Consumer resumed successfully");
}
```

#### Toggle Consumer State

```java
// Automatically pause if running, or resume if paused
boolean success = consumerManagementService.toggleConsumer("group-1");
```

#### Check Consumer Status

```java
// Check if a consumer is paused
boolean isPaused = consumerManagementService.isConsumerPaused("group-1");

// Check if a consumer is running
boolean isRunning = consumerManagementService.isConsumerRunning("group-1");
```

#### Bulk Operations

```java
// Pause all registered consumers
boolean success = consumerManagementService.pauseAllConsumers();

// Resume all registered consumers
boolean success = consumerManagementService.resumeAllConsumers();
```

#### Get Consumer Statistics

```java
// Get detailed statistics about a consumer
String stats = consumerManagementService.getConsumerStats("group-1");
System.out.println(stats);
```

#### List All Consumers

```java
// Get all registered listener IDs
Set<String> listenerIds = consumerManagementService.getAllListenerIds();
listenerIds.forEach(id -> logger.info("Registered consumer: {}", id));
```

### Creating @KafkaListener Consumers

To create a consumer that can be managed by the service:

```java
@Component
public class MyKafkaConsumer {

    @KafkaListener(
        id = "my-consumer-group",              // This ID is used for pause/resume
        topics = "my-topic",
        groupId = "my-consumer-group",
        containerFactory = "kafkaListenerContainerFactory",
        autoStartup = "true"
    )
    public void consume(String message) {
        // Process the message
        logger.info("Received: {}", message);
    }
}
```

The `id` parameter in `@KafkaListener` is the identifier you'll use with `KafkaConsumerManagementService` to pause/resume the consumer.

### Example Integration

```java
@Service
public class MessageProcessingService {

    private final KafkaConsumerManagementService consumerManagement;

    public MessageProcessingService(KafkaConsumerManagementService consumerManagement) {
        this.consumerManagement = consumerManagement;
    }

    public void handleMaintenanceMode(boolean enableMaintenance) {
        if (enableMaintenance) {
            // Pause all Kafka consumers during maintenance
            boolean success = consumerManagement.pauseAllConsumers();
            if (success) {
                logger.info("All consumers paused for maintenance");
            }
        } else {
            // Resume all consumers after maintenance
            boolean success = consumerManagement.resumeAllConsumers();
            if (success) {
                logger.info("All consumers resumed");
            }
        }
    }

    public void throttleConsumer(String consumerId, boolean shouldThrottle) {
        if (shouldThrottle) {
            consumerManagement.pauseConsumer(consumerId);
        } else {
            consumerManagement.resumeConsumer(consumerId);
        }
    }
}
```

## Configuration

### Kafka Consumer Configuration

Edit `src/main/resources/application.yml` to customize:

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      group-id: dlt-consumer-group
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      auto-offset-reset: earliest
      enable-auto-commit: true
      auto-commit-interval: 1000
      max-poll-records: 500
      session-timeout-ms: 30000
      heartbeat-interval-ms: 3000

    listener:
      ack-mode: batch
      concurrency: 3
      poll-timeout: 3000

# Custom configuration
dlt:
  kafka:
    topics:
      - topic-1
      - topic-2
    consumer-groups:
      - group-1
      - group-2
```

### Logging Configuration

Adjust logging levels in `application.yml`:

```yaml
logging:
  level:
    root: INFO
    com.example.dlt: DEBUG
    org.springframework.kafka: INFO
    org.apache.kafka: WARN
```

## API Reference

### KafkaConsumerManagementService Methods

| Method | Parameters | Return Type | Description |
|--------|-----------|-------------|-------------|
| `pauseConsumer` | `String listenerId` | `boolean` | Pauses a specific consumer by listener ID |
| `resumeConsumer` | `String listenerId` | `boolean` | Resumes a paused consumer |
| `toggleConsumer` | `String listenerId` | `boolean` | Toggles between paused and running states |
| `pauseAllConsumers` | None | `boolean` | Pauses all registered consumers |
| `resumeAllConsumers` | None | `boolean` | Resumes all registered consumers |
| `isConsumerPaused` | `String listenerId` | `boolean` | Checks if a consumer is paused |
| `isConsumerRunning` | `String listenerId` | `boolean` | Checks if a consumer is running |
| `stopConsumer` | `String listenerId` | `boolean` | Completely stops a consumer |
| `startConsumer` | `String listenerId` | `boolean` | Starts a stopped consumer |
| `getAllListenerIds` | None | `Set<String>` | Returns all registered listener IDs |
| `getConsumerStats` | `String listenerId` | `String` | Returns detailed consumer statistics |

## Error Handling

The service includes comprehensive error handling:

- **Null Checks**: Validates listener container existence
- **State Validation**: Ensures consumers are in valid states before operations
- **Exception Handling**: Catches and logs all exceptions
- **Warning Logs**: Provides detailed warning messages for failures
- **Boolean Returns**: All operations return `true` for success, `false` for failure

Example error handling:

```java
boolean success = consumerManagementService.pauseConsumer("non-existent-group");
if (!success) {
    // Check logs for detailed error message
    // Example log: "Failed to pause consumer: Listener container not found for ID 'non-existent-group'"
}
```

## Testing

Run tests with:

```bash
mvn test
```

## Best Practices

1. **Listener IDs**: Use descriptive, unique IDs for each `@KafkaListener`
2. **Error Handling**: Always check the boolean return value of management operations
3. **Logging**: Monitor logs for warning messages when operations fail
4. **Pause vs Stop**: Use `pause/resume` for temporary suspension, `stop/start` for complete lifecycle management
5. **Bulk Operations**: Be cautious with `pauseAllConsumers` in production environments
6. **Thread Safety**: The service is thread-safe and can be used from multiple threads

## Troubleshooting

### Consumer Not Found

**Problem**: `pauseConsumer` returns `false` with warning "Listener container not found"

**Solution**:
- Verify the listener ID in your `@KafkaListener` annotation matches the ID you're using
- Ensure the consumer has started successfully (check application logs)

### Consumer Not Pausing

**Problem**: `pauseConsumer` returns `false` with warning "Listener is not running"

**Solution**:
- Check if the consumer is actually running: `isConsumerRunning("listener-id")`
- Verify Kafka broker connectivity
- Check application.yml configuration

### Messages Still Being Consumed After Pause

**Problem**: Messages continue to be processed after calling `pauseConsumer`

**Solution**:
- Pause may take effect after the current batch is processed
- Check if the correct listener ID is being used
- Verify the pause was successful by checking the return value

## Contributing

1. Fork the repository
2. Create a feature branch
3. Commit your changes
4. Push to the branch
5. Create a Pull Request

## License

This project is licensed under the MIT License.

## Support

For issues, questions, or contributions, please open an issue in the repository.

## Authors

DLT Team

## Acknowledgments

- Spring Kafka team for the excellent framework
- Apache Kafka community
