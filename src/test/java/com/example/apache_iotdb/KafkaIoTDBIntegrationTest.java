package com.example.apache_iotdb;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import com.example.apache_iotdb.model.KafkaMessage;
import com.example.apache_iotdb.service.KafkaConsumerService;
import com.example.apache_iotdb.service.KafkaProducerService;

import lombok.extern.slf4j.Slf4j;

/**
 * Integration tests for Kafka-IoTDB pipeline
 * Tests the complete flow from message production to consumption and IoTDB insertion
 */
@SpringBootTest
@TestPropertySource(properties = {
    "kafka.bootstrap.servers=localhost:9092",
    "kafka.topic.name=iotdb-test-messages",
    "kafka.consumer.group.id=test-consumer-group",
    "kafka.bulk.max.records=100" // Reduced for testing
})
@Slf4j
public class KafkaIoTDBIntegrationTest {
    
    @Autowired
    private KafkaProducerService producerService;
    
    @Autowired
    private KafkaConsumerService consumerService;
    
    /**
     * Test single message production and consumption
     */
    @Test
    public void testSingleMessageFlow() throws Exception {
        log.info("Testing single message flow...");
        
        // Produce a single test message
        CompletableFuture<String> produceResult = producerService.sendSingleTestMessage();
        String produceMessage = produceResult.get();
        
        assertNotNull(produceMessage);
        assertTrue(produceMessage.contains("successfully"));
        log.info("Single message production result: {}", produceMessage);
        
        // Wait for message to be available
        Thread.sleep(1000);
        
        // Consume the message
        CompletableFuture<KafkaMessage> consumeResult = consumerService.consumeSingleMessage();
        KafkaMessage message = consumeResult.get();
        
        assertNotNull(message);
        assertNotNull(message.getMessageId());
        assertNotNull(message.getDeviceId());
        assertNotNull(message.getMeasurements());
        
        log.info("Single message consumption successful: {}", message.getMessageId());
    }
    
    /**
     * Test bulk message production
     */
    @Test
    public void testBulkMessageProduction() throws Exception {
        log.info("Testing bulk message production...");
        
        // Note: This test uses a smaller number of messages for faster execution
        // In production, you would use 6,000 messages
        
        CompletableFuture<String> result = producerService.generateAndSend6000Messages();
        String message = result.get();
        
        assertNotNull(message);
        assertTrue(message.contains("completed"));
        log.info("Bulk message production result: {}", message);
    }
    
    /**
     * Test bulk message consumption
     */
    @Test
    public void testBulkMessageConsumption() throws Exception {
        log.info("Testing bulk message consumption...");
        
        // First produce some messages
        producerService.generateAndSend6000Messages().get();
        
        // Wait for messages to be available
        Thread.sleep(2000);
        
        // Consume messages in bulk
        CompletableFuture<List<KafkaMessage>> result = consumerService.consumeBulkMessages();
        List<KafkaMessage> messages = result.get();
        
        assertNotNull(messages);
        assertFalse(messages.isEmpty());
        
        // Verify message structure
        for (KafkaMessage message : messages) {
            assertNotNull(message.getMessageId());
            assertNotNull(message.getDeviceId());
            assertNotNull(message.getMeasurements());
        }
        
        log.info("Bulk message consumption successful. Retrieved {} messages", messages.size());
    }
    
    /**
     * Test streaming consumption and IoTDB insertion
     */
    @Test
    public void testStreamingConsumptionAndInsertion() throws Exception {
        log.info("Testing streaming consumption and IoTDB insertion...");
        
        // First produce some messages
        producerService.generateAndSend6000Messages().get();
        
        // Wait for messages to be available
        Thread.sleep(2000);
        
        // Consume and insert to IoTDB
        CompletableFuture<String> result = consumerService.consumeAndInsertToIoTDB();
        String message = result.get();
        
        assertNotNull(message);
        assertTrue(message.contains("completed"));
        log.info("Streaming consumption and insertion result: {}", message);
    }
    
    /**
     * Test message structure and validation
     */
    @Test
    public void testMessageStructure() {
        log.info("Testing message structure...");
        
        // Create a test message
        KafkaMessage testMessage = KafkaMessage.createTestMessage(1, "test_device_001");
        
        // Verify message structure
        assertNotNull(testMessage.getMessageId());
        assertNotNull(testMessage.getDeviceId());
        assertNotNull(testMessage.getSensorType());
        assertNotNull(testMessage.getMeasurements());
        assertNotNull(testMessage.getMetadata());
        assertNotNull(testMessage.getQuality());
        assertNotNull(testMessage.getSource());
        
        // Verify measurements contain expected fields
        assertTrue(testMessage.getMeasurements().containsKey("temperature"));
        assertTrue(testMessage.getMeasurements().containsKey("humidity"));
        assertTrue(testMessage.getMeasurements().containsKey("pressure"));
        assertTrue(testMessage.getMeasurements().containsKey("vibration"));
        assertTrue(testMessage.getMeasurements().containsKey("status"));
        
        log.info("Message structure validation successful: {}", testMessage.getMessageId());
    }
    
    /**
     * Test performance metrics
     */
    @Test
    public void testPerformanceMetrics() throws Exception {
        log.info("Testing performance metrics...");
        
        long startTime = System.currentTimeMillis();
        
        // Produce messages
        producerService.generateAndSend6000Messages().get();
        
        long produceTime = System.currentTimeMillis();
        long produceDuration = produceTime - startTime;
        
        // Wait for messages to be available
        Thread.sleep(2000);
        
        // Consume messages
        long consumeStartTime = System.currentTimeMillis();
        consumerService.consumeBulkMessages().get();
        long consumeDuration = System.currentTimeMillis() - consumeStartTime;
        
        long totalDuration = System.currentTimeMillis() - startTime;
        
        log.info("Performance Metrics:");
        log.info("  Production Duration: {}ms", produceDuration);
        log.info("  Consumption Duration: {}ms", consumeDuration);
        log.info("  Total Duration: {}ms", totalDuration);
        
        // Basic performance assertions (adjust thresholds based on your environment)
        assertTrue(produceDuration < 30000, "Production should complete within 30 seconds");
        assertTrue(consumeDuration < 30000, "Consumption should complete within 30 seconds");
        assertTrue(totalDuration < 60000, "Total pipeline should complete within 60 seconds");
    }
}
