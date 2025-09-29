package com.example.apache_iotdb.service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.example.apache_iotdb.model.KafkaMessage;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Simple Bulk Kafka Consumer Service
 * Industry Standard Approach:
 * 1. Poll 6,000 messages from Kafka
 * 2. Single bulk insert to IoTDB
 * 3. Commit offsets only if ALL succeed
 * 4. No complex batching or async processing
 */
@Service
public class SimpleBulkKafkaConsumerService {

    @Autowired
    private OptimizedIoTDBService iotdbService;

    private static final Logger log = LoggerFactory.getLogger(SimpleBulkKafkaConsumerService.class);

    @Value("${kafka.bootstrap.servers:localhost:9092}")
    private String bootstrapServers;

    @Value("${kafka.topic.name:iotdb-messages}")
    private String topicName;

    @Value("${kafka.consumer.group.id:iotdb-consumer-group}")
    private String groupId;

    @Value("${kafka.consumer.auto.offset.reset:earliest}")
    private String autoOffsetReset;

    @Value("${kafka.consumer.max.poll.records:6000}")
    private int maxPollRecords;

    @Value("${kafka.consumer.session.timeout.ms:30000}")
    private int sessionTimeoutMs;

    @Value("${kafka.consumer.heartbeat.interval.ms:10000}")
    private int heartbeatIntervalMs;

    private final ObjectMapper objectMapper = new ObjectMapper();
    private KafkaConsumer<String, String> consumer;
    private final AtomicBoolean isRunning = new AtomicBoolean(false);
    private final AtomicLong totalProcessed = new AtomicLong(0);
    private final AtomicLong totalInserted = new AtomicLong(0);
    private final AtomicLong totalFailed = new AtomicLong(0);

    /**
     * Initialize Kafka Consumer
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
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, autoOffsetReset);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false); // Manual offset management
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords);
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, sessionTimeoutMs);
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, heartbeatIntervalMs);

        // Performance optimizations
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1024 * 1024); // 1MB
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 100); // 100ms
        props.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, 10 * 1024 * 1024); // 10MB

        consumer = new KafkaConsumer<>(props);
        log.info("Simple Bulk Kafka Consumer initialized for topic: {}", topicName);
    }

    /**
     * Start simple bulk consumption - Industry Standard Approach
     * 1. Poll 6,000 messages
     * 2. Single bulk insert to IoTDB
     * 3. Commit offsets only if ALL succeed
     */
    public CompletableFuture<String> startSimpleBulkConsumption() {
        return CompletableFuture.supplyAsync(() -> {
            initializeConsumer();

            isRunning.set(true);
            long startTime = System.currentTimeMillis();
            totalProcessed.set(0);
            totalInserted.set(0);
            totalFailed.set(0);

            try {
                consumer.subscribe(Collections.singletonList(topicName));
                log.info("Starting simple bulk consumption for topic: {}", topicName);

                // Poll for 6,000 messages
                long pollStartTime = System.currentTimeMillis();
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                long pollDuration = System.currentTimeMillis() - pollStartTime;

                if (records.isEmpty()) {
                    log.warn("No records received within timeout");
                    return "No records received";
                }

                log.info("Polled {} messages from Kafka", records.count());
                log.info("Polled {} records in {}ms", records.count(), pollDuration);

                long processingStartTime = System.currentTimeMillis();
                // Convert all records to KafkaMessage objects
                List<KafkaMessage> messages = new ArrayList<>();
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        KafkaMessage message = objectMapper.readValue(record.value(), KafkaMessage.class);
                        messages.add(message);
                        totalProcessed.incrementAndGet();
                    } catch (Exception e) {
                        log.error("Failed to deserialize message: {}", e.getMessage());
                        totalFailed.incrementAndGet();
                    }
                }
                long processingDuration = System.currentTimeMillis() - processingStartTime;
                log.info("Processed {} messages in during desrilation {}ms", messages.size(), processingDuration);
                log.info("Processed {} messages, {} failed during deserialization", 
                    totalProcessed.get(), totalFailed.get());

                // Single bulk insert to IoTDB
                if (!messages.isEmpty()) {
                    long iotdbStartTime = System.currentTimeMillis();
                    boolean bulkInsertSuccess = performBulkInsert(messages);
                    long iotdbDuration = System.currentTimeMillis() - iotdbStartTime;
                    log.info("IoTDB bulk insert completed in {}ms", iotdbDuration);
                    if (bulkInsertSuccess) {
                        // All messages inserted successfully - commit offsets
                        commitOffsetsSafely();
                        log.info("Successfully committed offsets for ALL {} records", totalInserted.get());
                    } else {
                        // Bulk insert failed - don't commit offsets
                        log.warn("Bulk insert failed - NOT committing offsets. Kafka will re-deliver the batch");
                    }
                }

                long duration = System.currentTimeMillis() - startTime;
                double rate = (totalProcessed.get() * 1000.0) / duration;

                String result = String.format(
                    "Simple bulk consumption completed. Processed: %d, Inserted: %d, Failed: %d, Duration: %dms, Rate: %.2f msg/sec, Success Rate: %.2f%%",
                    totalProcessed.get(), totalInserted.get(), totalFailed.get(), duration, rate,
                    totalProcessed.get() > 0 ? (totalInserted.get() * 100.0) / totalProcessed.get() : 0
                );

                log.info(result);
                return result;

            } catch (Exception e) {
                log.error("Error during simple bulk consumption: {}", e.getMessage(), e);
                return "Simple bulk consumption failed: " + e.getMessage();
            } finally {
                isRunning.set(false);
            }
        });
    }

    /**
     * Perform single bulk insert to IoTDB
     * Returns true if ALL messages were inserted successfully
     */
    private boolean performBulkInsert(List<KafkaMessage> messages) {
        long iotdbStartTime = System.currentTimeMillis();
        
        try {
            log.info("Starting IoTDB bulk insertion of {} messages", messages.size());
            
            // Get device path from first message
            String devicePath = "root.db.Kavach.TrainRRI." + messages.get(0).getDeviceId();
            
            // Get count before insertion
            long countBefore = iotdbService.getRecordCount(devicePath);
            log.info("Database count BEFORE insertion: {}", countBefore);
            
            // Single bulk insert of ALL messages
            int successCount = iotdbService.insertKafkaMessagesBulk(messages);
            
            if (successCount == messages.size()) {
                // All messages inserted successfully
                totalInserted.addAndGet(successCount);
                log.info("SUCCESS: All {} messages inserted to IoTDB", successCount);
                
                long iotdbEndTime = System.currentTimeMillis();
                long countAfter = iotdbService.getRecordCount(devicePath);
                long actualInserted = countAfter - countBefore;
                
                log.info("Bulk insert completed in {}ms. Expected: {}, Actual: {}", 
                    (iotdbEndTime - iotdbStartTime), successCount, actualInserted);
                log.info("Database count AFTER insertion: {} (Added: {})", countAfter, actualInserted);
                
                return true;
            } else {
                // Partial or complete failure
                totalFailed.addAndGet(messages.size());
                log.error("FAILURE: Only {} out of {} messages inserted", successCount, messages.size());
                return false;
            }
            
        } catch (Exception e) {
            long iotdbErrorTime = System.currentTimeMillis();
            log.error("FAILURE: Bulk insert failed for {} messages after {}ms: {}", 
                messages.size(), (iotdbErrorTime - iotdbStartTime), e.getMessage(), e);
            
            // Mark all messages as failed
            totalFailed.addAndGet(messages.size());
            return false;
        }
    }

    /**
     * Safely commit Kafka offsets
     */
    private void commitOffsetsSafely() {
        try {
            if (consumer != null) {
                consumer.commitSync();
                log.info("Successfully committed Kafka offsets");
            }
        } catch (Exception e) {
            log.error("Failed to commit offsets: {}", e.getMessage(), e);
        }
    }

    /**
     * Stop consumption
     */
    public void stopConsumption() {
        isRunning.set(false);
        log.info("Stopping simple bulk consumption...");
    }

    /**
     * Get current metrics
     */
    public CompletableFuture<String> getMetrics() {
        return CompletableFuture.supplyAsync(() -> {
            return String.format(
                "Simple Bulk Consumer Metrics - Processed: %d, Inserted: %d, Failed: %d, Running: %s",
                totalProcessed.get(), totalInserted.get(), totalFailed.get(), isRunning.get()
            );
        });
    }

    /**
     * Close consumer and cleanup resources
     */
    public void close() {
        stopConsumption();
        
        if (consumer != null) {
            consumer.close();
            log.info("Simple Bulk Kafka Consumer closed");
        }
    }
}
