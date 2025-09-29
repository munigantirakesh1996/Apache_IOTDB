package com.example.apache_iotdb.service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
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

import lombok.RequiredArgsConstructor;

/**
 * High-Performance Kafka Consumer Service
 * Optimized for consuming 6,000+ messages per second
 * Features:
 * - Multi-threaded processing
 * - Batch processing with configurable sizes
 * - Async IoTDB insertion
 * - Performance monitoring
 * - Memory-efficient processing
 */
@Service
@RequiredArgsConstructor
public class HighPerformanceKafkaConsumerService {
    
    @Autowired
    private OptimizedIoTDBService iotdbService;
    
    private static final Logger log = LoggerFactory.getLogger(HighPerformanceKafkaConsumerService.class);
    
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
    
    @Value("${kafka.consumer.max.poll.records:6000}")
    private int maxPollRecords;
    
    @Value("${kafka.consumer.session.timeout.ms:30000}")
    private int sessionTimeoutMs;
    
    @Value("${kafka.consumer.heartbeat.interval.ms:10000}")
    private int heartbeatIntervalMs;
    
    @Value("${kafka.bulk.batch.size:2000}")
    private int bulkBatchSize;
    
    @Value("${kafka.bulk.timeout.ms:1000}")
    private int bulkTimeoutMs;
    
    @Value("${kafka.bulk.max.records:6000}")
    private int maxRecords;
    
    @Value("${kafka.high.performance.threads:8}")
    private int processingThreads;
    
    
    private final ObjectMapper objectMapper = new ObjectMapper();
    private KafkaConsumer<String, String> consumer;
    private ExecutorService processingExecutor;
    private ScheduledExecutorService scheduledExecutor;
    private ConcurrentLinkedQueue<KafkaMessage> messageBuffer;
    private final AtomicBoolean isRunning = new AtomicBoolean(false);
    private final AtomicLong totalProcessed = new AtomicLong(0);
    private final AtomicLong totalInserted = new AtomicLong(0);
    private final AtomicLong startTime = new AtomicLong(0);
    
    // Simple failure tracking
    private final AtomicLong totalFailed = new AtomicLong(0);
    
    // Async operation tracking
    private final AtomicLong activeAsyncOperations = new AtomicLong(0);
    
    /**
     * Initialize High-Performance Kafka Consumer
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
        
        // High-performance consumer configuration
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, autoOffsetReset);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, enableAutoCommit);
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, autoCommitIntervalMs);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords);
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, sessionTimeoutMs);
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, heartbeatIntervalMs);
        
        // Performance optimizations for high throughput
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1024 * 1024); // 1MB
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 100); // 100ms
        props.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, 10 * 1024 * 1024); // 10MB
        props.put(ConsumerConfig.RECEIVE_BUFFER_CONFIG, 64 * 1024); // 64KB
        props.put(ConsumerConfig.SEND_BUFFER_CONFIG, 64 * 1024); // 64KB
        
        // Disable auto-commit for better control
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        
        consumer = new KafkaConsumer<>(props);
        processingExecutor = Executors.newFixedThreadPool(processingThreads);
        scheduledExecutor = Executors.newScheduledThreadPool(2);
        messageBuffer = new ConcurrentLinkedQueue<>();
        
        log.info("High-Performance Kafka Consumer initialized with {} processing threads", processingThreads);
    }
    
    
    /**
     * Start high-performance consumption with 6,000+ msg/sec capability
     */
    public CompletableFuture<String> startHighPerformanceConsumption() {
        return CompletableFuture.supplyAsync(() -> {
            initializeConsumer();
            
            isRunning.set(true);
            startTime.set(System.currentTimeMillis());
            totalProcessed.set(0);
            totalInserted.set(0);
            
            try {
                consumer.subscribe(Collections.singletonList(topicName));
                log.info("Starting high-performance consumption for topic: {}", topicName);
                
                // Start batch processor
                startBatchProcessor();
                
                // Start performance monitor
                startPerformanceMonitor();
                
                // Main consumption loop with offset management
                while (isRunning.get() && totalProcessed.get() < maxRecords) {
                    long pollStartTime = System.currentTimeMillis();
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(bulkTimeoutMs));
                    long pollEndTime = System.currentTimeMillis();
                    
                    if (records.isEmpty()) {
                        log.info("[POLL] {} - No records received, continuing...", 
                            java.time.Instant.now().toString());
                        continue;
                    }
                    
                    // Log polling details with timestamp
                    log.info("[POLL] {} - Polled {} messages in {}ms (Max: {})", 
                        java.time.Instant.now().toString(), 
                        records.count(), 
                        (pollEndTime - pollStartTime),
                        maxPollRecords);
                    
                    // Process records in parallel with offset tracking
                    processRecordsInParallelWithOffsetManagement(records);
                }
                
                // Process remaining messages in buffer
                processRemainingMessages();
                
                // Wait for all async processing to complete
                waitForAllProcessingToComplete();
                
                // Simple approach: Only commit offsets if ALL records were successfully inserted
                if (totalFailed.get() == 0 && totalInserted.get() == totalProcessed.get()) {
                    commitOffsetsSafely();
                    log.info("[OFFSET] {} - Successfully committed offsets for ALL {} records", 
                        java.time.Instant.now().toString(), totalInserted.get());
                } else {
                    log.warn("[OFFSET] {} - NOT committing offsets due to failures. Processed: {}, Inserted: {}, Failed: {}", 
                        java.time.Instant.now().toString(), totalProcessed.get(), totalInserted.get(), totalFailed.get());
                    log.warn("[OFFSET] Kafka will re-deliver the entire batch on next poll");
                }
                
                long duration = System.currentTimeMillis() - startTime.get();
                double rate = (totalProcessed.get() * 1000.0) / duration;
                
                String result = String.format(
                    "High-performance consumption completed. Processed: %d, Inserted: %d, Failed: %d, Duration: %dms, Rate: %.2f msg/sec, Success Rate: %.2f%%",
                    totalProcessed.get(), totalInserted.get(), totalFailed.get(), duration, rate,
                    totalProcessed.get() > 0 ? (totalInserted.get() * 100.0) / totalProcessed.get() : 0
                );
                
                log.info(result);
                return result;
                
            } catch (Exception e) {
                log.error("Error during high-performance consumption: {}", e.getMessage(), e);
                return "High-performance consumption failed: " + e.getMessage();
            } finally {
                isRunning.set(false);
            }
        });
    }
    
    /**
     * Process records in parallel with offset management for data integrity
     */
    private void processRecordsInParallelWithOffsetManagement(ConsumerRecords<String, String> records) {
        long processingStartTime = System.currentTimeMillis();
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        
        log.info("[PROCESSING] {} - Starting parallel processing of {} records with offset management", 
            java.time.Instant.now().toString(), records.count());
        
        for (ConsumerRecord<String, String> record : records) {
            CompletableFuture<Void> future = CompletableFuture.runAsync(() -> {
                try {
                    long recordStartTime = System.currentTimeMillis();
                    KafkaMessage message = objectMapper.readValue(record.value(), KafkaMessage.class);
                    messageBuffer.offer(message);
                    totalProcessed.incrementAndGet();
                    long recordEndTime = System.currentTimeMillis();
                    
                    if (totalProcessed.get() % 1000 == 0) {
                        log.info("[PROCESSING] {} - Processed {} messages (Record processing: {}ms)", 
                            java.time.Instant.now().toString(), 
                            totalProcessed.get(),
                            (recordEndTime - recordStartTime));
                    }
                } catch (Exception e) {
                    log.error("[PROCESSING] {} - Failed to process record: {}", 
                        java.time.Instant.now().toString(), e.getMessage());
                    totalFailed.incrementAndGet();
                }
            }, processingExecutor);
            
            futures.add(future);
        }
        
        // Wait for all processing to complete
        CompletableFuture.allOf(futures.toArray(new CompletableFuture<?>[0])).join();
        
        long processingEndTime = System.currentTimeMillis();
        log.info("[PROCESSING] {} - Completed parallel processing of {} records in {}ms", 
            java.time.Instant.now().toString(), 
            records.count(),
            (processingEndTime - processingStartTime));
    }
    
    
    /**
     * Start batch processor for IoTDB insertion
     */
    private void startBatchProcessor() {
        scheduledExecutor.scheduleAtFixedRate(() -> {
            if (!messageBuffer.isEmpty()) {
                List<KafkaMessage> batch = new ArrayList<>();
                KafkaMessage message;
                
                // Collect batch of messages
                while ((message = messageBuffer.poll()) != null && batch.size() < bulkBatchSize) {
                    batch.add(message);
                }
                
                if (!batch.isEmpty()) {
                    log.info("[BATCH] {} - Collected {} messages for IoTDB insertion (Buffer size: {})", 
                        java.time.Instant.now().toString(), 
                        batch.size(),
                        messageBuffer.size());
                    
                    // Insert batch to IoTDB asynchronously
                    insertBatchToIoTDBAsync(batch);
                }
            }
        }, 0, 100, TimeUnit.MILLISECONDS); // Process every 100ms
    }
    
    /**
     * Insert batch to IoTDB asynchronously - Simple bulk insert approach
     */
    private void insertBatchToIoTDBAsync(List<KafkaMessage> messages) {
        // Track async operation
        activeAsyncOperations.incrementAndGet();
        
        CompletableFuture.runAsync(() -> {
            long iotdbStartTime = System.currentTimeMillis();
            
            try {
                log.info("[IOTDB] {} - Starting IoTDB bulk insertion of {} messages", 
                    java.time.Instant.now().toString(), messages.size());
                
                // Get device path from first message
                String devicePath = "root.db.Kavach.TrainRRI." + messages.get(0).getDeviceId();
                
                // Get count before insertion
                long countBefore = iotdbService.getRecordCount(devicePath);
                log.info("[IOTDB] {} - Database count BEFORE insertion: {}", 
                    java.time.Instant.now().toString(), countBefore);
                
                // Single bulk insert of ALL messages at once
                int successCount = iotdbService.insertKafkaMessagesBulk(messages);
                
                if (successCount == messages.size()) {
                    // All messages inserted successfully
                    totalInserted.addAndGet(successCount);
                    log.info("[IOTDB] {} - SUCCESS: All {} messages inserted to IoTDB", 
                        java.time.Instant.now().toString(), successCount);
                } else {
                    // Partial or complete failure - mark as failed
                    totalFailed.addAndGet(messages.size());
                    log.error("[IOTDB] {} - FAILURE: Only {} out of {} messages inserted", 
                        java.time.Instant.now().toString(), successCount, messages.size());
                }
                
                long iotdbEndTime = System.currentTimeMillis();
                
                // Get count after insertion
                long countAfter = iotdbService.getRecordCount(devicePath);
                long actualInserted = countAfter - countBefore;
                
                log.info("[IOTDB] {} - Bulk insert completed in {}ms. Expected: {}, Actual: {}", 
                    java.time.Instant.now().toString(), 
                    (iotdbEndTime - iotdbStartTime),
                    successCount, actualInserted);
                
                log.info("[IOTDB] {} - Database count AFTER insertion: {} (Added: {})", 
                    java.time.Instant.now().toString(), countAfter, actualInserted);
                
            } catch (Exception e) {
                long iotdbErrorTime = System.currentTimeMillis();
                log.error("[IOTDB] {} - FAILURE: Bulk insert failed for {} messages after {}ms: {}", 
                    java.time.Instant.now().toString(),
                    messages.size(),
                    (iotdbErrorTime - iotdbStartTime),
                    e.getMessage(), e);
                
                // Mark all messages as failed
                totalFailed.addAndGet(messages.size());
            } finally {
                // Mark async operation as complete
                activeAsyncOperations.decrementAndGet();
                log.debug("[ASYNC] {} - Completed async IoTDB operation. Active operations: {}", 
                    java.time.Instant.now().toString(), activeAsyncOperations.get());
            }
        }, processingExecutor);
    }
    
    
    
    /**
     * Process remaining messages in buffer
     */
    private void processRemainingMessages() {
        List<KafkaMessage> remainingMessages = new ArrayList<>();
        KafkaMessage message;
        
        while ((message = messageBuffer.poll()) != null) {
            remainingMessages.add(message);
        }
        
        if (!remainingMessages.isEmpty()) {
            insertBatchToIoTDBAsync(remainingMessages);
        }
    }
    
    /**
     * Wait for all async processing to complete (production-ready approach)
     * This ensures no data loss and proper offset management
     * @return true if all processing was successful, false if any failures occurred
     */
    private boolean waitForAllProcessingToComplete() {
        int maxWaitTime = 30000; // 30 seconds max wait
        int checkInterval = 100; // Check every 100ms
        int totalChecks = maxWaitTime / checkInterval;
        
        log.info("Waiting for all async processing to complete...");
        
        for (int i = 0; i < totalChecks; i++) {
            // Check if buffer is empty, ALL records were processed, AND no async operations are running
            if (messageBuffer.isEmpty() && 
                totalInserted.get() == totalProcessed.get() && 
                activeAsyncOperations.get() == 0) {
                boolean allSuccessful = (totalFailed.get() == 0);
                log.info("All processing completed. Processed: {}, Inserted: {}, Failed: {}, Active Async: {}, Success: {}", 
                    totalProcessed.get(), totalInserted.get(), totalFailed.get(), activeAsyncOperations.get(), allSuccessful);
                return allSuccessful;
            }
            
            try {
                Thread.sleep(checkInterval);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Wait interrupted: {}", e.getMessage());
                break;
            }
            
            if (i % 10 == 0) { // Log every 1 second
                log.info("Still processing... Buffer size: {}, Processed: {}, Inserted: {}, Failed: {}, Active Async: {}", 
                    messageBuffer.size(), totalProcessed.get(), totalInserted.get(), totalFailed.get(), activeAsyncOperations.get());
            }
        }
        
        // If we reach here, check if all records were actually inserted
        boolean allRecordsInserted = (totalInserted.get() == totalProcessed.get());
        boolean allSuccessful = (totalFailed.get() == 0) && allRecordsInserted;
        
        if (!allRecordsInserted) {
            long missingRecords = totalProcessed.get() - totalInserted.get();
            totalFailed.addAndGet(missingRecords);
            log.error("Timeout reached with {} missing records. Adding to failed count.", missingRecords);
        }
        
        log.warn("Timeout reached. Final status - Processed: {}, Inserted: {}, Failed: {}, Buffer size: {}, Active Async: {}, Success: {}", 
            totalProcessed.get(), totalInserted.get(), totalFailed.get(), messageBuffer.size(), activeAsyncOperations.get(), allSuccessful);
        return allSuccessful;
    }
    
    /**
     * Safely commit Kafka offsets only after successful processing
     */
    private void commitOffsetsSafely() {
        try {
            if (consumer != null) {
                consumer.commitSync();
                log.info("[OFFSET] Successfully committed Kafka offsets");
            }
        } catch (Exception e) {
            log.error("[OFFSET] Failed to commit offsets: {}", e.getMessage(), e);
        }
    }
    
    /**
     * Start performance monitoring
     */
    private void startPerformanceMonitor() {
        scheduledExecutor.scheduleAtFixedRate(() -> {
            if (isRunning.get()) {
                long currentTime = System.currentTimeMillis();
                long duration = currentTime - startTime.get();
                double rate = (totalProcessed.get() * 1000.0) / duration;
                
                log.info("Performance Monitor - Processed: {}, Rate: {:.2f} msg/sec, Buffer size: {}", 
                    totalProcessed.get(), rate, messageBuffer.size());
            }
        }, 5, 5, TimeUnit.SECONDS);
    }
    
    /**
     * Stop high-performance consumption
     */
    public void stopConsumption() {
        isRunning.set(false);
        log.info("Stopping high-performance consumption...");
    }
    
    /**
     * Get current performance metrics
     */
    public CompletableFuture<Map<String, Object>> getPerformanceMetrics() {
        return CompletableFuture.supplyAsync(() -> {
            Map<String, Object> metrics = new HashMap<>();
            long currentTime = System.currentTimeMillis();
            long duration = currentTime - startTime.get();
            
            metrics.put("isRunning", isRunning.get());
            metrics.put("totalProcessed", totalProcessed.get());
            metrics.put("totalInserted", totalInserted.get());
            metrics.put("totalFailed", totalFailed.get());
            metrics.put("bufferSize", messageBuffer.size());
            metrics.put("duration", duration);
            metrics.put("rate", (totalProcessed.get() * 1000.0) / duration);
            metrics.put("successRate", totalProcessed.get() > 0 ? (totalInserted.get() * 100.0) / totalProcessed.get() : 0);
            metrics.put("timestamp", currentTime);
            
            return metrics;
        });
    }
    
    /**
     * Close consumer and cleanup resources
     */
    public void close() {
        stopConsumption();
        
        if (consumer != null) {
            consumer.close();
            log.info("High-Performance Kafka Consumer closed");
        }
        
        
        if (processingExecutor != null) {
            processingExecutor.shutdown();
        }
        
        if (scheduledExecutor != null) {
            scheduledExecutor.shutdown();
        }
    }
}
