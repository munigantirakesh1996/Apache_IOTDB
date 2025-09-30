package com.example.apache_iotdb.service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.example.apache_iotdb.model.KafkaMessage;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.RequiredArgsConstructor;

/**
 * Kafka Consumer Service for bulk message retrieval and processing
 * Optimized for consuming 6,000 messages and preparing for IoTDB insertion
 */
@Service
@RequiredArgsConstructor
public class KafkaConsumerService {
    
    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerService.class);
    
    @Value("${kafka.bootstrap.servers:localhost:9092}")
    private String bootstrapServers;
    
    @Value("${kafka.topic.name:iotdb-messages}")
    private String topicName;
    
    @Value("${kafka.consumer.group.id:iotdb-consumer-group}")
    private String groupId;
    
    @Value("${kafka.consumer.auto.offset.reset:earliest}")
    private String autoOffsetReset;
    
    @Value("${kafka.consumer.enable.auto.commit:true}")
    private boolean enableAutoCommit;
    
    @Value("${kafka.consumer.auto.commit.interval.ms:1000}")
    private int autoCommitIntervalMs;
    
    @Value("${kafka.consumer.max.poll.records:1000}")
    private int maxPollRecords;
    
    @Value("${kafka.consumer.session.timeout.ms:30000}")
    private int sessionTimeoutMs;
    
    @Value("${kafka.consumer.heartbeat.interval.ms:10000}")
    private int heartbeatIntervalMs;
    
    @Value("${kafka.bulk.batch.size:1000}")
    private int bulkBatchSize;
    
    @Value("${kafka.bulk.timeout.ms:5000}")
    private int bulkTimeoutMs;
    
    @Value("${kafka.bulk.max.records:6000}")
    private int maxRecords;
    
    // @Autowired
    // private OptimizedIoTDBService iotdbService;
    
    private final ObjectMapper objectMapper = new ObjectMapper();
    private KafkaConsumer<String, String> consumer;
    private ExecutorService executorService;
    
    /**
     * Initialize Kafka Consumer with optimized configuration
     */
    public void initializeConsumer() {
        if (consumer != null) {
            return;
        }
        
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        
        // Consumer configuration
        // props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, autoOffsetReset);
        // props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, enableAutoCommit);
        // props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, autoCommitIntervalMs);
        // props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords);
        // props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, sessionTimeoutMs);
        // props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, heartbeatIntervalMs);
        
        // // Performance optimizations
        // props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1);
        // props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);
        // props.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, 1048576);
        
        // props.put("bootstrap.servers", kafkaBootstrapServers);
        // props.put("group.id", groupId);

        // props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        // props.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");

        props.put("auto.offset.reset", "latest");
        props.put("enable.auto.commit", "false");

        props.put("session.timeout.ms", "45000");
        props.put("heartbeat.interval.ms", "15000");

        props.put("max.poll.records", "5000");
        props.put("fetch.min.bytes", "1");
        props.put("fetch.max.bytes", "52428800"); // 50 MB
        props.put("fetch.max.wait.ms", "500");
        props.put("max.partition.fetch.bytes", "10485760"); // 10 MB
        props.put("connections.max.idle.ms", "540000");
        consumer = new KafkaConsumer<>(props);
        executorService = Executors.newFixedThreadPool(2);
        
        log.info("Kafka Consumer initialized for topic: {}", topicName);
    }
    
    /**
     * Consume messages in bulk and return them as a list
     */
    public CompletableFuture<List<KafkaMessage>> consumeBulkMessages() {
        return CompletableFuture.supplyAsync(() -> {
            initializeConsumer();
            
            List<KafkaMessage> messages = new ArrayList<>();
            AtomicInteger processedCount = new AtomicInteger(0);
            AtomicLong startTime = new AtomicLong(System.currentTimeMillis());
            
            try {
                consumer.subscribe(Collections.singletonList(topicName));
                log.info("Subscribed to topic: {}", topicName);
                
                while (processedCount.get() < maxRecords) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(bulkTimeoutMs));
                    
                    if (records.isEmpty()) {
                        log.warn("No records received within timeout. Processed: {}", processedCount.get());
                        break;
                    }
                    
                    for (ConsumerRecord<String, String> record : records) {
                        try {
                            KafkaMessage message = objectMapper.readValue(record.value(), KafkaMessage.class);
                            messages.add(message);
                            processedCount.incrementAndGet();
                            
                            if (processedCount.get() % 100 == 0) {
                                log.info("Processed {} messages", processedCount.get());
                            }
                            
                            if (processedCount.get() >= maxRecords) {
                                break;
                            }
                        } catch (JsonProcessingException e) {
                            log.error("Failed to deserialize message: {}", e.getMessage());
                        }
                    }
                }
                
                long duration = System.currentTimeMillis() - startTime.get();
                log.info("Bulk consumption completed. Messages: {}, Duration: {}ms, Rate: {:.2f} msg/sec",
                    processedCount.get(), duration, (processedCount.get() * 1000.0) / duration);
                
            } catch (Exception e) {
                log.error("Error during bulk consumption: {}", e.getMessage(), e);
                throw new RuntimeException("Bulk consumption failed", e);
            }
            
            return messages;
        }, executorService);
    }
    
    /**
     * Consume messages and directly insert into IoTDB (streaming approach)
     */
    public CompletableFuture<String> consumeAndInsertToIoTDB() {
        return CompletableFuture.supplyAsync(() -> {
            initializeConsumer();
            
            AtomicInteger processedCount = new AtomicInteger(0);
            AtomicInteger insertedCount = new AtomicInteger(0);
            AtomicInteger errorCount = new AtomicInteger(0);
            AtomicLong startTime = new AtomicLong(System.currentTimeMillis());
            
            try {
                consumer.subscribe(Collections.singletonList(topicName));
                log.info("Starting streaming consumption and IoTDB insertion...");
                
                List<KafkaMessage> batch = new ArrayList<>();
                
                while (processedCount.get() < maxRecords) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(bulkTimeoutMs));
                    
                    if (records.isEmpty()) {
                        log.warn("No records received within timeout. Processed: {}", processedCount.get());
                        break;
                    }
                    
                    for (ConsumerRecord<String, String> record : records) {
                        try {
                            KafkaMessage message = objectMapper.readValue(record.value(), KafkaMessage.class);
                            batch.add(message);
                            processedCount.incrementAndGet();
                            
                            // Process batch when it reaches the batch size
                            if (batch.size() >= bulkBatchSize || processedCount.get() >= maxRecords) {
                                try {
                                    // Insert batch to IoTDB
                                    insertBatchToIoTDB(batch);
                                    insertedCount.addAndGet(batch.size());
                                    log.info("Inserted batch of {} messages to IoTDB", batch.size());
                                } catch (Exception e) {
                                    errorCount.addAndGet(batch.size());
                                    log.error("Failed to insert batch to IoTDB: {}", e.getMessage());
                                }
                                batch.clear();
                            }
                            
                            if (processedCount.get() >= maxRecords) {
                                break;
                            }
                        } catch (JsonProcessingException e) {
                            log.error("Failed to deserialize message: {}", e.getMessage());
                            errorCount.incrementAndGet();
                        }
                    }
                }
                
                // Process remaining messages in batch
                if (!batch.isEmpty()) {
                    try {
                        insertBatchToIoTDB(batch);
                        insertedCount.addAndGet(batch.size());
                        log.info("Inserted final batch of {} messages to IoTDB", batch.size());
                    } catch (Exception e) {
                        errorCount.addAndGet(batch.size());
                        log.error("Failed to insert final batch to IoTDB: {}", e.getMessage());
                    }
                }
                
                long duration = System.currentTimeMillis() - startTime.get();
                String result = String.format(
                    "Streaming consumption completed. Processed: %d, Inserted: %d, Errors: %d, Duration: %dms, Rate: %.2f msg/sec",
                    processedCount.get(), insertedCount.get(), errorCount.get(), duration,
                    (processedCount.get() * 1000.0) / duration
                );
                
                log.info(result);
                return result;
                
            } catch (Exception e) {
                log.error("Error during streaming consumption: {}", e.getMessage(), e);
                return "Streaming consumption failed: " + e.getMessage();
            }
        }, executorService);
    }
    
    /**
     * Insert a batch of messages to IoTDB
     */
    private void insertBatchToIoTDB(List<KafkaMessage> messages) throws Exception {
        // Convert KafkaMessage to IoTDB format and insert
        // This would integrate with your existing OptimizedIoTDBService
        log.debug("Inserting batch of {} messages to IoTDB", messages.size());
        
        // For now, we'll simulate the insertion
        // In a real implementation, you would convert KafkaMessage to your IoTDB data format
        // and use the existing IoTDB service methods
        
        // Example integration:
        // iotdbService.insertBulkKafkaMessages(messages);
        
        // Simulate processing time
        Thread.sleep(10);
    }
    
    /**
     * Consume a single message for testing
     */
    public CompletableFuture<KafkaMessage> consumeSingleMessage() {
        return CompletableFuture.supplyAsync(() -> {
            initializeConsumer();
            
            try {
                consumer.subscribe(Collections.singletonList(topicName));
                log.info("Waiting for single message from topic: {}", topicName);
                
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(10));
                
                if (records.isEmpty()) {
                    throw new RuntimeException("No messages received within timeout");
                }
                
                ConsumerRecord<String, String> record = records.iterator().next();
                KafkaMessage message = objectMapper.readValue(record.value(), KafkaMessage.class);
                
                log.info("Received single message: {}", message.getMessageId());
                return message;
                
            } catch (Exception e) {
                log.error("Failed to consume single message: {}", e.getMessage(), e);
                throw new RuntimeException("Single message consumption failed", e);
            }
        }, executorService);
    }
    
    /**
     * Close consumer and cleanup resources
     */
    public void close() {
        if (consumer != null) {
            consumer.close();
            log.info("Kafka Consumer closed");
        }
        if (executorService != null) {
            executorService.shutdown();
        }
    }
}
