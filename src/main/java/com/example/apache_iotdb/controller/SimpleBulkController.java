package com.example.apache_iotdb.controller;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.example.apache_iotdb.service.KafkaProducerService;
import com.example.apache_iotdb.service.SimpleBulkKafkaConsumerService;

/**
 * Simple Bulk Controller
 * Industry Standard REST API for 6,000 message bulk processing
 */
@RestController
@RequestMapping("/api/simple-bulk")
public class SimpleBulkController {

    private static final Logger log = LoggerFactory.getLogger(SimpleBulkController.class);

    @Autowired
    private SimpleBulkKafkaConsumerService simpleBulkConsumerService;

    @Autowired
    private KafkaProducerService producerService;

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
     * Start simple bulk consumption
     * Polls 6,000 messages and performs single bulk insert
     */
    @PostMapping("/start-consumption")
    public ResponseEntity<Map<String, Object>> startSimpleBulkConsumption() {
        try {
            log.info("Starting simple bulk consumption...");

            CompletableFuture<String> result = simpleBulkConsumerService.startSimpleBulkConsumption();
            String message = result.get();

            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("message", message);
            response.put("operation", "simple_bulk_consumption");
            response.put("approach", "Industry Standard - Single 6,000 Bulk Insert");
            response.put("offsetManagement", "Commit only if ALL succeed, retry on failure");

            log.info("Simple bulk consumption completed: {}", message);
            return ResponseEntity.ok(response);

        } catch (Exception e) {
            log.error("Failed to start simple bulk consumption: {}", e.getMessage(), e);

            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", "Failed to start simple bulk consumption: " + e.getMessage());
            errorResponse.put("operation", "simple_bulk_consumption");

            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }

    /**
     * Get current metrics
     */
    @GetMapping("/metrics")
    public ResponseEntity<Map<String, Object>> getMetrics() {
        try {
            CompletableFuture<String> metrics = simpleBulkConsumerService.getMetrics();
            String metricsMessage = metrics.get();

            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("metrics", metricsMessage);
            response.put("timestamp", System.currentTimeMillis());

            return ResponseEntity.ok(response);

        } catch (Exception e) {
            log.error("Failed to get metrics: {}", e.getMessage(), e);

            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", "Failed to get metrics: " + e.getMessage());

            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }

    /**
     * Stop consumption
     */
    @PostMapping("/stop-consumption")
    public ResponseEntity<Map<String, Object>> stopConsumption() {
        try {
            simpleBulkConsumerService.stopConsumption();

            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("message", "Simple bulk consumption stopped");
            response.put("timestamp", System.currentTimeMillis());

            return ResponseEntity.ok(response);

        } catch (Exception e) {
            log.error("Failed to stop consumption: {}", e.getMessage(), e);

            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", "Failed to stop consumption: " + e.getMessage());

            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }


}
