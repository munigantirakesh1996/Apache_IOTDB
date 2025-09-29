# Kafka-IoTDB Integration Implementation

## Overview
This implementation provides a complete solution for processing 6,000 Kafka messages and inserting them into IoTDB database using Kafka KRaft mode (no ZooKeeper dependency).

## Architecture

```
Kafka Producer → Kafka Topic → Kafka Consumer → IoTDB Bulk Insert → IoTDB Database
```

## Components

### 1. Kafka Producer Service (`KafkaProducerService`)
- **Purpose**: Generate and send 6,000 test messages to Kafka topic
- **Features**:
  - Bulk message production with parallel processing
  - Optimized Kafka producer configuration
  - Performance monitoring and metrics
  - Error handling and retry logic

### 2. Kafka Consumer Service (`KafkaConsumerService`)
- **Purpose**: Consume messages in bulk and prepare for IoTDB insertion
- **Features**:
  - Bulk message consumption (up to 6,000 messages)
  - Streaming consumption with direct IoTDB insertion
  - Configurable batch sizes and timeouts
  - Parallel processing for high throughput

### 3. Integration Controller (`KafkaIoTDBController`)
- **Purpose**: REST API endpoints for the complete pipeline
- **Endpoints**:
  - `POST /api/kafka-iotdb/produce-6000-messages` - Generate and send 6,000 messages
  - `POST /api/kafka-iotdb/produce-single-message` - Send single test message
  - `GET /api/kafka-iotdb/consume-bulk-messages` - Consume messages in bulk
  - `POST /api/kafka-iotdb/consume-and-insert-to-iotdb` - Stream consumption with IoTDB insertion
  - `POST /api/kafka-iotdb/complete-pipeline` - End-to-end pipeline execution

### 4. Message Model (`KafkaMessage`)
- **Purpose**: Structured message format for Kafka-IoTDB integration
- **Fields**:
  - `messageId`: Unique identifier
  - `timestamp`: Message timestamp
  - `deviceId`: Device identifier
  - `sensorType`: Type of sensor data
  - `measurements`: Key-value sensor data
  - `metadata`: Additional message metadata
  - `quality`: Data quality indicator
  - `source`: Message source identifier

## Configuration

### Kafka Configuration (application.properties)
```properties
# Kafka Connection
kafka.bootstrap.servers=localhost:9092
kafka.topic.name=iotdb-messages

# Consumer Settings
kafka.consumer.group.id=iotdb-consumer-group
kafka.consumer.max.poll.records=1000
kafka.consumer.session.timeout.ms=30000

# Producer Settings
kafka.producer.acks=all
kafka.producer.retries=3
kafka.producer.batch.size=16384
kafka.producer.compression.type=snappy

# Bulk Processing
kafka.bulk.batch.size=1000
kafka.bulk.max.records=6000
```

### IoTDB Configuration
```properties
# IoTDB Connection
iotdb.host=localhost
iotdb.port=6667
iotdb.username=root
iotdb.password=root

# Performance Settings
iotdb.batch.size=1000
iotdb.connection.pool.size=10
iotdb.enable.compression=true
```

## Usage Instructions

### 1. Start Kafka Server (KRaft Mode)
```bash
# Windows
start-kafka-kraft.bat

# Linux/Mac
cd kafka_2.13-3.9.1
bin/kafka-server-start.sh config/kraft/server.properties
```

### 2. Start IoTDB Server
```bash
# Start IoTDB server on localhost:6667
# Ensure IoTDB is running before starting the application
```

### 3. Start Spring Boot Application
```bash
mvn spring-boot:run
```

### 4. Test the Pipeline

#### Option A: Complete End-to-End Pipeline
```bash
curl -X POST http://localhost:9095/api/kafka-iotdb/complete-pipeline
```

#### Option B: Step-by-Step Testing
```bash
# 1. Produce 6,000 messages
curl -X POST http://localhost:9095/api/kafka-iotdb/produce-6000-messages

# 2. Consume and insert to IoTDB
curl -X POST http://localhost:9095/api/kafka-iotdb/consume-and-insert-to-iotdb
```

#### Option C: Individual Operations
```bash
# Send single test message
curl -X POST http://localhost:9095/api/kafka-iotdb/produce-single-message

# Consume bulk messages
curl -X GET http://localhost:9095/api/kafka-iotdb/consume-bulk-messages

# Check system status
curl -X GET http://localhost:9095/api/kafka-iotdb/status
```

## Performance Characteristics

### Expected Performance (6,000 messages)
- **Production Rate**: ~200-500 messages/second
- **Consumption Rate**: ~300-600 messages/second
- **Total Pipeline Time**: 30-60 seconds
- **Memory Usage**: ~100-200MB for message processing
- **Throughput**: Optimized for bulk operations

### Optimization Features
- **Parallel Processing**: Multi-threaded message production and consumption
- **Batch Operations**: Configurable batch sizes for optimal performance
- **Compression**: Snappy compression for Kafka messages
- **Connection Pooling**: Optimized IoTDB connection management
- **Bulk Inserts**: Efficient IoTDB bulk insertion operations

## Testing

### Unit Tests
```bash
mvn test -Dtest=KafkaIoTDBIntegrationTest
```

### Integration Tests
- Single message flow testing
- Bulk message production testing
- Bulk message consumption testing
- Streaming consumption and IoTDB insertion
- Performance metrics validation

## Monitoring and Troubleshooting

### Logs
- Application logs: `logs/iotdb-microservice.log`
- Kafka logs: `kafka_2.13-3.9.1/logs/`
- IoTDB logs: Check IoTDB server logs

### Common Issues
1. **Kafka Connection Issues**: Ensure Kafka server is running on localhost:9092
2. **IoTDB Connection Issues**: Verify IoTDB server is running on localhost:6667
3. **Memory Issues**: Increase JVM heap size for large message volumes
4. **Timeout Issues**: Adjust consumer and producer timeout settings

### Performance Tuning
- Increase `kafka.producer.batch.size` for higher throughput
- Adjust `kafka.consumer.max.poll.records` for batch processing
- Optimize `iotdb.batch.size` for IoTDB insertion performance
- Configure appropriate thread pool sizes

## Dependencies

### Maven Dependencies
- `kafka-clients:3.9.1` - Kafka client library
- `spring-kafka` - Spring Kafka integration
- `jackson-databind` - JSON serialization
- `iotdb-session:1.2.2` - IoTDB client library

### System Requirements
- Java 17+
- Apache Kafka 3.9.1+
- Apache IoTDB 1.2.2+
- Minimum 2GB RAM for 6,000 message processing
- SSD storage recommended for optimal performance

## Next Steps

1. **Production Deployment**: Configure for production environment
2. **Monitoring**: Add comprehensive monitoring and alerting
3. **Scaling**: Implement horizontal scaling for higher throughput
4. **Data Validation**: Add message validation and error handling
5. **Backup/Recovery**: Implement data backup and recovery procedures
