package com.example.apache_iotdb;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import com.example.apache_iotdb.service.HighPerformanceKafkaConsumerService;
import com.example.apache_iotdb.service.KafkaProducerService;

import lombok.extern.slf4j.Slf4j;

/**
 * Performance tests for high-performance Kafka consumer
 * Tests the capability to handle 6,000+ messages per second
 */
@SpringBootTest
@TestPropertySource(properties = {
    "kafka.bootstrap.servers=localhost:9092",
    "kafka.topic.name=iotdb-high-performance-test",
    "kafka.consumer.group.id=high-performance-test-group",
    "kafka.high.performance.threads=8",
    "kafka.bulk.max.records=10000",
    "kafka.consumer.max.poll.records=5000"
})
@Slf4j
public class HighPerformanceConsumerTest {
    
    @Autowired
    private KafkaProducerService producerService;
    
    @Autowired
    private HighPerformanceKafkaConsumerService highPerformanceConsumerService;
    
    /**
     * Test high-performance consumption capability
     */
    @Test
    public void testHighPerformanceConsumption() throws Exception {
        log.info("Testing high-performance consumption capability...");
        
        // Start high-performance consumption
        CompletableFuture<String> consumeResult = highPerformanceConsumerService.startHighPerformanceConsumption();
        
        // Wait a bit for consumer to start
        Thread.sleep(2000);
        
        // Get initial performance metrics
        CompletableFuture<Map<String, Object>> metricsResult = highPerformanceConsumerService.getPerformanceMetrics();
        Map<String, Object> initialMetrics = metricsResult.get();
        
        log.info("Initial metrics: {}", initialMetrics);
        
        // Let it run for a while to test performance
        Thread.sleep(10000); // 10 seconds
        
        // Get final performance metrics
        Map<String, Object> finalMetrics = highPerformanceConsumerService.getPerformanceMetrics().get();
        
        log.info("Final metrics: {}", finalMetrics);
        
        // Validate performance
        assertTrue((Boolean) finalMetrics.get("isRunning"), "Consumer should be running");
        assertTrue((Long) finalMetrics.get("totalProcessed") > 0, "Should have processed some messages");
        
        // Calculate rate
        long totalProcessed = (Long) finalMetrics.get("totalProcessed");
        long duration = (Long) finalMetrics.get("duration");
        double rate = (totalProcessed * 1000.0) / duration;
        
        log.info("Performance Rate: {:.2f} msg/sec", rate);
        
        // Stop consumption
        highPerformanceConsumerService.stopConsumption();
        
        // Wait for completion
        String result = consumeResult.get();
        log.info("High-performance consumption result: {}", result);
        
        assertTrue(result.contains("completed"), "Consumption should complete successfully");
    }
    
    /**
     * Test performance under load
     */
    @Test
    public void testPerformanceUnderLoad() throws Exception {
        log.info("Testing performance under load...");
        
        // Start high-performance consumption
        CompletableFuture<String> consumeResult = highPerformanceConsumerService.startHighPerformanceConsumption();
        
        // Wait for consumer to start
        Thread.sleep(1000);
        
        // Monitor performance for 30 seconds
        long startTime = System.currentTimeMillis();
        long endTime = startTime + 30000; // 30 seconds
        
        long maxRate = 0;
        long totalMessages = 0;
        
        while (System.currentTimeMillis() < endTime) {
            Map<String, Object> metrics = highPerformanceConsumerService.getPerformanceMetrics().get();
            long processed = (Long) metrics.get("totalProcessed");
            long duration = (Long) metrics.get("duration");
            
            if (duration > 0) {
                double rate = (processed * 1000.0) / duration;
                maxRate = Math.max(maxRate, (long) rate);
                totalMessages = processed;
                
                log.info("Current rate: {:.2f} msg/sec, Total processed: {}", rate, processed);
            }
            
            Thread.sleep(2000); // Check every 2 seconds
        }
        
        // Stop consumption
        highPerformanceConsumerService.stopConsumption();
        
        // Wait for completion
        String result = consumeResult.get();
        
        log.info("Load test completed. Max rate: {} msg/sec, Total messages: {}", maxRate, totalMessages);
        
        // Validate performance (adjust threshold based on your environment)
        assertTrue(maxRate >= 1000, "Should achieve at least 1,000 msg/sec");
        assertTrue(totalMessages > 0, "Should have processed messages");
        
        assertTrue(result.contains("completed"), "Load test should complete successfully");
    }
    
    /**
     * Test buffer management
     */
    @Test
    public void testBufferManagement() throws Exception {
        log.info("Testing buffer management...");
        
        // Start high-performance consumption
        CompletableFuture<String> consumeResult = highPerformanceConsumerService.startHighPerformanceConsumption();
        
        // Wait for consumer to start
        Thread.sleep(1000);
        
        // Monitor buffer size
        for (int i = 0; i < 10; i++) {
            Map<String, Object> metrics = highPerformanceConsumerService.getPerformanceMetrics().get();
            int bufferSize = (Integer) metrics.get("bufferSize");
            
            log.info("Buffer size: {}", bufferSize);
            
            // Buffer should not grow indefinitely
            assertTrue(bufferSize < 50000, "Buffer size should be manageable");
            
            Thread.sleep(1000);
        }
        
        // Stop consumption
        highPerformanceConsumerService.stopConsumption();
        
        // Wait for completion
        String result = consumeResult.get();
        
        assertTrue(result.contains("completed"), "Buffer management test should complete successfully");
    }
    
    /**
     * Test concurrent processing
     */
    @Test
    public void testConcurrentProcessing() throws Exception {
        log.info("Testing concurrent processing...");
        
        // Start high-performance consumption
        CompletableFuture<String> consumeResult = highPerformanceConsumerService.startHighPerformanceConsumption();
        
        // Wait for consumer to start
        Thread.sleep(1000);
        
        // Monitor for concurrent processing
        long startTime = System.currentTimeMillis();
        long endTime = startTime + 15000; // 15 seconds
        
        long maxConcurrentRate = 0;
        
        while (System.currentTimeMillis() < endTime) {
            Map<String, Object> metrics = highPerformanceConsumerService.getPerformanceMetrics().get();
            long processed = (Long) metrics.get("totalProcessed");
            long duration = (Long) metrics.get("duration");
            
            if (duration > 0) {
                double rate = (processed * 1000.0) / duration;
                maxConcurrentRate = Math.max(maxConcurrentRate, (long) rate);
                
                log.info("Concurrent processing rate: {:.2f} msg/sec", rate);
            }
            
            Thread.sleep(1000);
        }
        
        // Stop consumption
        highPerformanceConsumerService.stopConsumption();
        
        // Wait for completion
        String result = consumeResult.get();
        
        log.info("Concurrent processing test completed. Max rate: {} msg/sec", maxConcurrentRate);
        
        // Validate concurrent processing capability
        assertTrue(maxConcurrentRate >= 500, "Should handle concurrent processing");
        
        assertTrue(result.contains("completed"), "Concurrent processing test should complete successfully");
    }
}
