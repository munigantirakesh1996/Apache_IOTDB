package com.example.apache_iotdb.controller;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.example.apache_iotdb.model.KafkaMessage;
import com.example.apache_iotdb.service.KafkaConsumerService;
import com.example.apache_iotdb.service.KafkaProducerService;

import lombok.extern.slf4j.Slf4j;

/**
 * REST Controller for Kafka-IoTDB integration endpoints
 * Handles producer, consumer, and bulk processing operations
 */
@RestController
@RequestMapping("/api/kafka-iotdb")
@Slf4j
public class KafkaIoTDBController {
    
    @Autowired
    private KafkaProducerService producerService;
    
    @Autowired
    private KafkaConsumerService consumerService;
    
    @Autowired
    private com.example.apache_iotdb.service.HighPerformanceKafkaConsumerService highPerformanceConsumerService;
    
    /**
     * Generate and send 6,000 test messages to Kafka
     */
    @PostMapping("/produce-6000-messages")
    public ResponseEntity<Map<String, Object>> produce6000Messages() {
        try {
            log.info("Starting production of 6,000 test messages...");
            
            CompletableFuture<String> result = producerService.generateAndSend6000Messages();
            String message = result.get();
            
            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("message", message);
            response.put("operation", "produce_6000_messages");
            
            log.info("Message production completed: {}", message);
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            log.error("Failed to produce messages: {}", e.getMessage(), e);
            
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", "Failed to produce messages: " + e.getMessage());
            errorResponse.put("operation", "produce_6000_messages");
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
    
    /**
     * Generate and send 6,000 real-time IoTDB messages to Kafka
     * Based on existing IoTDB6000RPS service structure
     */
    @PostMapping("/produce-6000-realtime-iotdb-messages")
    public ResponseEntity<Map<String, Object>> produce6000RealTimeIoTDBMessages() {
        try {
            log.info("Starting production of 6,000 real-time IoTDB messages...");
            
            CompletableFuture<String> result = producerService.generateAndSend6000Messages();
            String message = result.get();
            
            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("message", message);
            response.put("operation", "produce_6000_realtime_iotdb_messages");
            response.put("dataType", "IoTDB TrainRRI Kavach Data");
            response.put("measurements", "80+ IoTDB measurements per message");
            response.put("devicePath", "root.db.Kavach.TrainRRI.Station_101");
            
            log.info("Real-time IoTDB message production completed: {}", message);
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            log.error("Failed to produce real-time IoTDB messages: {}", e.getMessage(), e);
            
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", "Failed to produce real-time IoTDB messages: " + e.getMessage());
            errorResponse.put("operation", "produce_6000_realtime_iotdb_messages");
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
    
    /**
     * Send a single test message to Kafka
     */
    @PostMapping("/produce-single-message")
    public ResponseEntity<Map<String, Object>> produceSingleMessage() {
        try {
            log.info("Sending single test message...");
            
            CompletableFuture<String> result = producerService.sendSingleTestMessage();
            String message = result.get();
            
            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("message", message);
            response.put("operation", "produce_single_message");
            
            log.info("Single message sent: {}", message);
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            log.error("Failed to send single message: {}", e.getMessage(), e);
            
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", "Failed to send single message: " + e.getMessage());
            errorResponse.put("operation", "produce_single_message");
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
    
    /**
     * Consume messages in bulk from Kafka
     */
    @GetMapping("/consume-bulk-messages")
    public ResponseEntity<Map<String, Object>> consumeBulkMessages(
            @RequestParam(defaultValue = "6000") int maxMessages) {
        try {
            log.info("Starting bulk consumption of up to {} messages...", maxMessages);
            
            CompletableFuture<List<KafkaMessage>> result = consumerService.consumeBulkMessages();
            List<KafkaMessage> messages = result.get();
            
            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("message", "Bulk consumption completed");
            response.put("operation", "consume_bulk_messages");
            response.put("messageCount", messages.size());
            response.put("messages", messages.subList(0, Math.min(10, messages.size()))); // Show first 10 messages
            
            log.info("Bulk consumption completed. Retrieved {} messages", messages.size());
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            log.error("Failed to consume bulk messages: {}", e.getMessage(), e);
            
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", "Failed to consume bulk messages: " + e.getMessage());
            errorResponse.put("operation", "consume_bulk_messages");
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
    
    /**
     * Consume messages and directly insert into IoTDB (streaming approach)
     */
    @PostMapping("/consume-and-insert-to-iotdb")
    public ResponseEntity<Map<String, Object>> consumeAndInsertToIoTDB() {
        try {
            log.info("Starting streaming consumption and IoTDB insertion...");
            
            CompletableFuture<String> result = consumerService.consumeAndInsertToIoTDB();
            String message = result.get();
            
            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("message", message);
            response.put("operation", "consume_and_insert_to_iotdb");
            
            log.info("Streaming consumption and insertion completed: {}", message);
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            log.error("Failed to consume and insert to IoTDB: {}", e.getMessage(), e);
            
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", "Failed to consume and insert to IoTDB: " + e.getMessage());
            errorResponse.put("operation", "consume_and_insert_to_iotdb");
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
    
    /**
     * Complete end-to-end pipeline: Produce 6,000 messages and consume them into IoTDB
     */
    @PostMapping("/complete-pipeline")
    public ResponseEntity<Map<String, Object>> completePipeline() {
        try {
            log.info("Starting complete Kafka-IoTDB pipeline...");
            
            // Step 1: Produce messages
            log.info("Step 1: Producing 6,000 messages...");
            CompletableFuture<String> produceResult = producerService.generateAndSend6000Messages();
            String produceMessage = produceResult.get();
            
            // Wait a bit for messages to be available
            Thread.sleep(2000);
            
            // Step 2: Consume and insert to IoTDB
            log.info("Step 2: Consuming messages and inserting to IoTDB...");
            CompletableFuture<String> consumeResult = consumerService.consumeAndInsertToIoTDB();
            String consumeMessage = consumeResult.get();
            
            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("message", "Complete pipeline executed successfully");
            response.put("operation", "complete_pipeline");
            response.put("produceResult", produceMessage);
            response.put("consumeResult", consumeMessage);
            
            log.info("Complete pipeline executed successfully");
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            log.error("Failed to execute complete pipeline: {}", e.getMessage(), e);
            
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", "Failed to execute complete pipeline: " + e.getMessage());
            errorResponse.put("operation", "complete_pipeline");
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
    
    /**
     * High-performance consumption for 6,000+ msg/sec
     */
    @PostMapping("/high-performance-consume")
    public ResponseEntity<Map<String, Object>> highPerformanceConsume() {
        try {
            log.info("Starting high-performance consumption for 6,000+ msg/sec...");
            
            CompletableFuture<String> result = highPerformanceConsumerService.startHighPerformanceConsumption();
            String message = result.get();
            
            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("message", message);
            response.put("operation", "high_performance_consume");
            response.put("capability", "6000+ msg/sec");
            
            log.info("High-performance consumption completed: {}", message);
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            log.error("Failed to start high-performance consumption: {}", e.getMessage(), e);
            
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", "Failed to start high-performance consumption: " + e.getMessage());
            errorResponse.put("operation", "high_performance_consume");
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
    
    /**
     * Get performance metrics for high-performance consumer
     */
    @GetMapping("/performance-metrics")
    public ResponseEntity<Map<String, Object>> getPerformanceMetrics() {
        try {
            CompletableFuture<Map<String, Object>> result = highPerformanceConsumerService.getPerformanceMetrics();
            Map<String, Object> metrics = result.get();
            
            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("metrics", metrics);
            
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            log.error("Failed to get performance metrics: {}", e.getMessage(), e);
            
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", "Failed to get performance metrics: " + e.getMessage());
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
    
    /**
     * Stop high-performance consumption
     */
    @PostMapping("/stop-high-performance-consume")
    public ResponseEntity<Map<String, Object>> stopHighPerformanceConsume() {
        try {
            highPerformanceConsumerService.stopConsumption();
            
            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("message", "High-performance consumption stopped");
            response.put("operation", "stop_high_performance_consume");
            
            log.info("High-performance consumption stopped");
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            log.error("Failed to stop high-performance consumption: {}", e.getMessage(), e);
            
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", "Failed to stop high-performance consumption: " + e.getMessage());
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
    
    /**
     * Get system status and configuration
     */
    @GetMapping("/status")
    public ResponseEntity<Map<String, Object>> getStatus() {
        Map<String, Object> status = new HashMap<>();
        status.put("status", "running");
        status.put("kafkaProducer", "initialized");
        status.put("kafkaConsumer", "initialized");
        status.put("highPerformanceConsumer", "available");
        status.put("iotdbService", "available");
        status.put("capability", "6000+ msg/sec");
        status.put("timestamp", System.currentTimeMillis());
        
        return ResponseEntity.ok(status);
    }
}
