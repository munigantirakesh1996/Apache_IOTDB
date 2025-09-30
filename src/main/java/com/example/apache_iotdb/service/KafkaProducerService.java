package com.example.apache_iotdb.service;

import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.example.apache_iotdb.model.KafkaMessage;
import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.RequiredArgsConstructor;

/**
 * Kafka Producer Service for sending messages to Kafka topic
 * Optimized for bulk message production (6,000 messages)
 */
@Service
@RequiredArgsConstructor
public class KafkaProducerService {
    
    private static final Logger log = LoggerFactory.getLogger(KafkaProducerService.class);
    
    @Value("${kafka.bootstrap.servers:localhost:9092}")
    private String bootstrapServers;
    
    @Value("${kafka.topic.name:iotdb-messages}")
    private String topicName;
    
    @Value("${kafka.producer.acks:all}")
    private String acks;
    
    @Value("${kafka.producer.retries:3}")
    private int retries;
    
    @Value("${kafka.producer.batch.size:16384}")
    private int batchSize;
    
    @Value("${kafka.producer.linger.ms:5}")
    private int lingerMs;
    
    @Value("${kafka.producer.buffer.memory:33554432}")
    private long bufferMemory;
    
    @Value("${kafka.producer.compression.type:snappy}")
    private String compressionType;
    
    private final ObjectMapper objectMapper = new ObjectMapper();
    private Producer<String, String> producer;
    private ExecutorService executorService;
    
    /**
     * Initialize Kafka Producer with optimized configuration
     */
    public void initializeProducer() {
        if (producer != null) {
            return;
        }
        
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        
        // Performance optimizations
        // props.put(ProducerConfig.ACKS_CONFIG, acks);
        // props.put(ProducerConfig.RETRIES_CONFIG, retries);
        // props.put(ProducerConfig.BATCH_SIZE_CONFIG, batchSize);
        // props.put(ProducerConfig.LINGER_MS_CONFIG, lingerMs);
        // props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, bufferMemory);
        // props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, compressionType);
        
        // // Reliability settings
        // props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        // props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        // props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // Key is String, VALUE is BYTES
        // props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        // props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);

        // Fast & safe tuning (adjust as needed)
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);//1
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 200);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 30);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 1_048_576);         // 1 MB
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 536_870_912L);   // 512 MB
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");      // or "snappy"
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30_000);
        
        producer = new KafkaProducer<>(props);
        executorService = Executors.newFixedThreadPool(40);
        
        log.info("Kafka Producer initialized with bootstrap servers: {}", bootstrapServers);
    }
    
    /**
     * Send a single message to Kafka topic
     */
    public CompletableFuture<RecordMetadata> sendMessage(KafkaMessage message) {
        initializeProducer();
        return CompletableFuture.supplyAsync(() -> {
            try {
                String jsonMessage = objectMapper.writeValueAsString(message);
                ProducerRecord<String, String> record = new ProducerRecord<>(
                    topicName, 
                    message.getDeviceId(), 
                    jsonMessage
                );
                
                return producer.send(record).get();
            } catch (Exception e) {
                log.error("Failed to send message: {}", e.getMessage(), e);
                throw new RuntimeException("Failed to send message", e);
            }
        }, executorService != null ? executorService : Executors.newFixedThreadPool(40));
    }
    
    /**
     * Send multiple messages in parallel (bulk operation)
     */
    public CompletableFuture<List<RecordMetadata>> sendBulkMessages(List<KafkaMessage> messages) {
        initializeProducer();
        return CompletableFuture.supplyAsync(() -> {
            return messages.parallelStream()
                .map(this::sendMessage)
                .map(CompletableFuture::join)
                .toList();
        }, executorService != null ? executorService : Executors.newFixedThreadPool(40));
    }
    
    /**
     * Generate and send 6,000 test messages
     */
    public CompletableFuture<String> generateAndSend6000Messages() {
        initializeProducer();
        return CompletableFuture.supplyAsync(() -> {
            
            long startTime = System.currentTimeMillis();
            AtomicInteger successCount = new AtomicInteger(0);
            AtomicInteger errorCount = new AtomicInteger(0);
            
            log.info("Starting to generate and send 6,000 test messages...");
            
            // Generate messages in batches for better performance
            int messageBatchSize = 1000;
            int totalMessages = 6000;
            
            for (int batch = 0; batch < totalMessages / messageBatchSize; batch++) {
                int startIndex = batch * messageBatchSize;
                int endIndex = Math.min(startIndex + messageBatchSize, totalMessages);
                
                List<KafkaMessage> batchMessages = IntStream.range(startIndex, endIndex)
                    .mapToObj(i -> KafkaMessage.createRealTimeIoTDBMessage(i, "Station_100"))
                    .toList();
                
                try {
                    List<RecordMetadata> results = sendBulkMessages(batchMessages).get();
                    successCount.addAndGet(results.size());
                    
                    if (batch % 10 == 0) {
                        log.info("Sent batch {}/{} - Total sent: {}", 
                            batch + 1, totalMessages / messageBatchSize, successCount.get());
                    }
                } catch (Exception e) {
                    errorCount.addAndGet(messageBatchSize);
                    log.error("Failed to send batch {}: {}", batch, e.getMessage());
                }
            }
            
            long endTime = System.currentTimeMillis();
            long duration = endTime - startTime;
            
            String result = String.format(
                "Message generation completed. Success: %d, Errors: %d, Duration: %dms, Rate: %.2f msg/sec",
                successCount.get(), errorCount.get(), duration, 
                (successCount.get() * 1000.0) / duration
            );
            
            log.info(result);
            return result;
        }, executorService != null ? executorService : Executors.newFixedThreadPool(4));
    }
    
    /**
     * Send a single test message
     */
    public CompletableFuture<String> sendSingleTestMessage() {
        initializeProducer();
        return CompletableFuture.supplyAsync(() -> {
            
            KafkaMessage testMessage = KafkaMessage.createTestMessage(0, "test_device");
            
            try {
                RecordMetadata metadata = sendMessage(testMessage).get();
                return String.format("Test message sent successfully. Topic: %s, Partition: %d, Offset: %d",
                    metadata.topic(), metadata.partition(), metadata.offset());
            } catch (Exception e) {
                log.error("Failed to send test message: {}", e.getMessage(), e);
                return "Failed to send test message: " + e.getMessage();
            }
        }, executorService != null ? executorService : Executors.newFixedThreadPool(4));
    }
    
    /**
     * Close producer and cleanup resources
     */
    public void close() {
        if (producer != null) {
            producer.close();
            log.info("Kafka Producer closed");
        }
        if (executorService != null) {
            executorService.shutdown();
        }
    }
}
