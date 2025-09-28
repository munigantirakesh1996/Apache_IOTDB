package com.example.apache_iotdb.service;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.List;
import java.util.ArrayList;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.session.Session;
import org.apache.iotdb.tsfile.file.metadata.enums.TSDataType;
import org.apache.iotdb.tsfile.write.record.Tablet;
import org.apache.iotdb.tsfile.write.schema.MeasurementSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class IoTDB6000RPS {
    
   private static final Logger log = LoggerFactory.getLogger(IoTDBService.class);
    
    // IoTDB Session - should be injected or initialized
    private Session session;
       public IoTDB6000RPS() {
        try {
            session = new Session("localhost", 6667, "root", "root");
            session.open();
            log.info("Connected to IoTDB successfully.");
        } catch (IoTDBConnectionException e) {
            log.error("Failed to initialize IoTDB session: {}", e.getMessage(), e);
            session = null; // Absorb error, do not throw
        }
    }
    
    private final int TARGET_RPS = 6000; // Requests per second
    private final int THREAD_POOL_SIZE = 1000; // Reasonable thread pool size
    private final long NANO_PER_SECOND = 1_000_000_000L;
    private final long REQUEST_INTERVAL_NANOS = NANO_PER_SECOND / TARGET_RPS; // ~166,667 nanoseconds between requests
    
    private final AtomicInteger requestCounter = new AtomicInteger(0);
    private final AtomicLong startTime = new AtomicLong();
    
    /**
     * Option 1: Precise Rate-Limited Approach
     * Maintains exact 6000 RPS by controlling request timing
     */
    public void insert6000RequestsPerSecond(int durationSeconds) throws InterruptedException {
        if (session == null) {
            log.warn("IoTDB session is not initialized. Data insertion skipped.");
            return;
        }

        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(THREAD_POOL_SIZE);
        startTime.set(System.nanoTime());
        
        log.info("Starting 6000 RPS load test for {} seconds", durationSeconds);
        
        // Schedule requests with precise timing
        for (int second = 0; second < durationSeconds; second++) {
            for (int requestInSecond = 0; requestInSecond < TARGET_RPS; requestInSecond++) {
                final int recordIndex = (second * TARGET_RPS) + requestInSecond;
                
                // Calculate exact delay for this request
                long delayNanos = (second * NANO_PER_SECOND) + (requestInSecond * REQUEST_INTERVAL_NANOS);
                
                scheduler.schedule(() -> {
                    insertSingleRecord(recordIndex);
                }, delayNanos, TimeUnit.NANOSECONDS);
            }
        }
        
        // Wait for all requests to complete
        scheduler.shutdown();
        boolean completed = scheduler.awaitTermination(durationSeconds + 10, TimeUnit.SECONDS);
        
        if (completed) {
            long totalDuration = (System.nanoTime() - startTime.get()) / 1_000_000; // Convert to milliseconds
            int totalRequests = requestCounter.get();
            double actualRPS = (double) totalRequests / (totalDuration / 1000.0);
            log.info("Completed {} requests in {} ms. Actual RPS: {}", 
                     totalRequests, totalDuration, String.format("%.2f", actualRPS));
        } else {
            log.warn("Load test did not complete within expected time");
        }
    }
    
    /**
     * Option 2: Token Bucket Rate Limiter Approach
     * More flexible and handles bursts better
     */
    public void insert6000RPSWithTokenBucket(int durationSeconds) throws InterruptedException {
        if (session == null) {
            log.warn("IoTDB session is not initialized. Data insertion skipped.");
            return;
        }

        ExecutorService executor = Executors.newFixedThreadPool(THREAD_POOL_SIZE);
        TokenBucketRateLimiter rateLimiter = new TokenBucketRateLimiter(TARGET_RPS, TARGET_RPS); // 6000 tokens, refill 6000/sec
        
        startTime.set(System.nanoTime());
        int totalRequests = durationSeconds * TARGET_RPS;
        
        log.info("Starting token bucket 6000 RPS load test for {} seconds ({} total requests)", 
                 durationSeconds, totalRequests);
        
        // Submit all requests, but they'll be rate-limited
        for (int i = 0; i < totalRequests; i++) {
            final int recordIndex = i;
            
            executor.submit(() -> {
                try {
                    // Wait for token (rate limiting)
                    rateLimiter.acquire();
                    insertSingleRecord(recordIndex);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    log.error("Request {} interrupted", recordIndex);
                }
            });
        }
        
        executor.shutdown();
        boolean completed = executor.awaitTermination(durationSeconds + 30, TimeUnit.SECONDS);
        
        if (completed) {
            long totalDuration = (System.nanoTime() - startTime.get()) / 1_000_000;
            int completedRequests = requestCounter.get();
            double actualRPS = (double) completedRequests / (totalDuration / 1000.0);
            log.info("Completed {} requests in {} ms. Actual RPS: {}", 
                     completedRequests, totalDuration, String.format("%.2f", actualRPS));
        } else {
            log.warn("Load test did not complete within expected time");
        }
    }
    
    /**
     * Option 3: Fixed Rate Approach (Most Reliable)
     * Uses ScheduledExecutorService with fixed rate
     */
    public void insert6000RPSFixedRate(int durationSeconds) throws InterruptedException {
        if (session == null) {
            log.warn("IoTDB session is not initialized. Data insertion skipped.");
            return;
        }

        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(THREAD_POOL_SIZE);
        startTime.set(System.nanoTime());
        
        log.info("Starting fixed rate 6000 RPS load test for {} seconds", durationSeconds);
        
        // Schedule at fixed rate of 1 request every 166.67 microseconds
        ScheduledFuture<?> scheduledTask = scheduler.scheduleAtFixedRate(() -> {
            int currentRequest = requestCounter.getAndIncrement();
            
            // Stop after duration
            long elapsedNanos = System.nanoTime() - startTime.get();
            if (elapsedNanos >= (durationSeconds * NANO_PER_SECOND)) {
                return; // This task will be cancelled externally
            }
            
            insertSingleRecord(currentRequest);
            
        }, 0, REQUEST_INTERVAL_NANOS, TimeUnit.NANOSECONDS);
        
        // Let it run for specified duration
        Thread.sleep(durationSeconds * 1000);
        
        // Cancel and shutdown
        scheduledTask.cancel(false);
        scheduler.shutdown();
        boolean completed = scheduler.awaitTermination(10, TimeUnit.SECONDS);
        
        long totalDuration = (System.nanoTime() - startTime.get()) / 1_000_000;
        int totalRequests = requestCounter.get();
        double actualRPS = (double) totalRequests / (totalDuration / 1000.0);
        
        log.info("Completed {} requests in {} ms. Actual RPS: {}", 
                 totalRequests, totalDuration, String.format("%.2f", actualRPS));
    }
    
    /**
     * Helper method to insert a single record
     */
    private void insertSingleRecord(int recordIndex) {
        try {
            long baseTime = System.currentTimeMillis();
            String devicePath = "root.db.Kavach.TrainRRI.Train_1";
            
            // Create schema (you should cache this for better performance)
            List<MeasurementSchema> schemaList = createMeasurementSchema();
            
            // Create tablet for single record
            Tablet tablet = new Tablet(devicePath, schemaList, 1);
            tablet.addTimestamp(0, baseTime + recordIndex);
            
            // Add all 80 measurements
            tablet.addValue("abs_loc_correction", 0, recordIndex % 100);
            tablet.addValue("abs_loc_reset", 0, (recordIndex % 2 == 0) ? "Y" : "N");
            tablet.addValue("adj_line_cnt", 0, recordIndex % 10);
            tablet.addValue("adj_loc_dir", 0, "Dir" + (recordIndex % 2));
            tablet.addValue("appr_stn_ilc_ibs_id", 0, recordIndex % 1000);
            tablet.addValue("approaching_signal_distance", 0, 100 + (recordIndex % 500));
            tablet.addValue("authority_type", 0, "Type" + (recordIndex % 3));
            tablet.addValue("authorized_speed", 0, 50 + (recordIndex % 150));
            tablet.addValue("border_rfid_tag", 0, recordIndex % 10000);
            tablet.addValue("classified_speed_info", 0, "SpeedClass" + (recordIndex % 5));
            tablet.addValue("crc", 0, "CRC" + recordIndex);
            tablet.addValue("created_at", 0, "2025-09-27T08:55:" + String.format("%02d", recordIndex % 60));
            tablet.addValue("current_sig_aspect", 0, "Aspect" + (recordIndex % 4));
            tablet.addValue("message_date", 0, "2025-09-27");
            tablet.addValue("dist_dup_tag", 0, recordIndex % 200);
            tablet.addValue("dst_loco_sos", 0, (recordIndex % 2 == 0) ? "SOS_ON" : "SOS_OFF");
            tablet.addValue("frame_number", 0, recordIndex);
            tablet.addValue("frame_offset", 0, "Offset" + (recordIndex % 10));
            tablet.addValue("gp_count_info", 0, recordIndex % 50);
            tablet.addValue("gradient_info", 0, "Gradient" + (recordIndex % 6));
            tablet.addValue("lc_info", 0, "LC" + (recordIndex % 8));
            tablet.addValue("line_name", 0, "Line" + (recordIndex % 10));
            tablet.addValue("line_number", 0, "L" + (recordIndex % 100));
            tablet.addValue("lm_count_info", 0, recordIndex % 20);
            tablet.addValue("ma_wrt_sig", 0, 200 + (recordIndex % 300));
            tablet.addValue("mac_code", 0, "MAC" + recordIndex);
            tablet.addValue("message_length", 0, 100 + (recordIndex % 50));
            tablet.addValue("message_sequence", 0, recordIndex);
            tablet.addValue("new_ma", 0, 300 + (recordIndex % 200));
            tablet.addValue("next_sig_aspect", 0, "NextAspect" + (recordIndex % 4));
            tablet.addValue("next_stn_comm", 0, "Comm" + (recordIndex % 5));
            tablet.addValue("nms_system_id", 0, recordIndex % 1000);
            tablet.addValue("onboard_kavach_identity", 0, 1000 + (recordIndex % 1000));
            tablet.addValue("packet_message_length", 0, 50 + (recordIndex % 50));
            tablet.addValue("packet_message_sequence", 0, recordIndex % 100);
            tablet.addValue("packet_name", 0, "Packet" + recordIndex);
            tablet.addValue("receiver_identifier", 0, 2000 + (recordIndex % 1000));
            tablet.addValue("ref_frame_num_tlm", 0, recordIndex % 500);
            tablet.addValue("ref_offset_int_tlm", 0, recordIndex % 100);
            tablet.addValue("ref_profile_id", 0, recordIndex % 200);
            tablet.addValue("req_shorten_ma", 0, (recordIndex % 2 == 0) ? "YES" : "NO");
            tablet.addValue("rfid_info_list", 0, "RFIDList" + recordIndex);
            tablet.addValue("route_rfid_cnt", 0, recordIndex % 30);
            tablet.addValue("self_tin_list", 0, "TIN" + recordIndex);
            tablet.addValue("sender_identifier", 0, 3000 + (recordIndex % 1000));
            tablet.addValue("signal_ov", 0, recordIndex % 100);
            tablet.addValue("specific_protocol", 0, "Protocol" + (recordIndex % 3));
            tablet.addValue("speed_info", 0, "Speed" + (recordIndex % 10));
            tablet.addValue("ssp_count_info", 0, recordIndex % 40);
            tablet.addValue("start_dist_to_loc_reset", 0, 50 + (recordIndex % 200));
            tablet.addValue("stationary_kavach_id", 0, 4000 + (recordIndex % 1000));
            tablet.addValue("stop_signal", 0, (recordIndex % 2 == 0) ? "STOP" : "GO");
            tablet.addValue("sub_packet_length_tsrp", 0, 20 + (recordIndex % 30));
            tablet.addValue("sub_packet_tsrp", 0, "TSRP" + recordIndex);
            tablet.addValue("sub_pkt_len_gp", 0, 10 + (recordIndex % 20));
            tablet.addValue("sub_pkt_len_lc", 0, 15 + (recordIndex % 25));
            tablet.addValue("sub_pkt_len_ma", 0, 25 + (recordIndex % 25));
            tablet.addValue("sub_pkt_len_ssp", 0, 30 + (recordIndex % 20));
            tablet.addValue("sub_pkt_len_tcp", 0, 35 + (recordIndex % 25));
            tablet.addValue("sub_pkt_len_tsp", 0, 40 + (recordIndex % 20));
            tablet.addValue("sub_pkt_len_tag", 0, 45 + (recordIndex % 25));
            tablet.addValue("sub_pkt_type", 0, "Type" + (recordIndex % 5));
            tablet.addValue("sub_pkt_type_gp", 0, "GPType" + (recordIndex % 5));
            tablet.addValue("sub_pkt_type_lc", 0, "LCType" + (recordIndex % 5));
            tablet.addValue("sub_pkt_type_ssp", 0, "SSPType" + (recordIndex % 5));
            tablet.addValue("sub_pkt_type_tcp", 0, "TCPType" + (recordIndex % 5));
            tablet.addValue("sub_pkt_type_tsp", 0, "TSPType" + (recordIndex % 5));
            tablet.addValue("sub_pkt_type_tag", 0, "TagType" + (recordIndex % 5));
            tablet.addValue("system_version", 0, 1 + (recordIndex % 10));
            tablet.addValue("message_time", 0, "08:55:" + String.format("%02d", recordIndex % 60));
            tablet.addValue("to_count_info", 0, recordIndex % 15);
            tablet.addValue("track_cond_cnt", 0, recordIndex % 25);
            tablet.addValue("track_cond_info", 0, "TrackCond" + recordIndex);
            tablet.addValue("train_length_info_sts", 0, "LengthSTS" + (recordIndex % 3));
            tablet.addValue("train_section_type", 0, "Section" + (recordIndex % 4));
            tablet.addValue("trn_len_info_type", 0, "LenType" + (recordIndex % 3));
            tablet.addValue("tsr_count", 0, recordIndex % 20);
            tablet.addValue("tsr_info", 0, "TSR" + recordIndex);
            tablet.addValue("tsr_status", 0, (recordIndex % 2 == 0) ? "ACTIVE" : "INACTIVE");
            tablet.addValue("type_of_signal", 0, "SignalType" + (recordIndex % 3));
            tablet.rowSize = 1;
            
            // Insert without synchronization for true concurrency
            session.insertTablet(tablet);
            
            // Update counter
            int completed = requestCounter.incrementAndGet();
            if (completed % 1000 == 0) {
                log.debug("Completed {} requests", completed);
            }
            
        } catch (Exception e) {
            log.error("Error inserting record {}: {}", recordIndex, e.getMessage());
        }
    }
    
    /**
     * Token Bucket Rate Limiter Implementation
     */
    private static class TokenBucketRateLimiter {
        private final int capacity;
        private final double refillRate;
        private double tokens;
        private long lastRefillTime;
        
        public TokenBucketRateLimiter(int capacity, double refillRate) {
            this.capacity = capacity;
            this.refillRate = refillRate;
            this.tokens = capacity;
            this.lastRefillTime = System.nanoTime();
        }
        
        public synchronized void acquire() throws InterruptedException {
            while (tokens < 1) {
                refill();
                if (tokens < 1) {
                    Thread.sleep(0, 100000); // Sleep for 0.1ms
                }
            }
            tokens--;
        }
        
        private void refill() {
            long now = System.nanoTime();
            double timeElapsed = (now - lastRefillTime) / 1_000_000_000.0; // Convert to seconds
            tokens = Math.min(capacity, tokens + timeElapsed * refillRate);
            lastRefillTime = now;
        }
    }
    
    /**
     * Create measurement schema (cache this for better performance)
     */
    private List<MeasurementSchema> createMeasurementSchema() {
        List<MeasurementSchema> schemaList = new ArrayList<>();
        schemaList.add(new MeasurementSchema("abs_loc_correction", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("abs_loc_reset", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("adj_line_cnt", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("adj_loc_dir", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("appr_stn_ilc_ibs_id", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("approaching_signal_distance", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("authority_type", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("authorized_speed", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("border_rfid_tag", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("classified_speed_info", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("crc", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("created_at", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("current_sig_aspect", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("message_date", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("dist_dup_tag", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("dst_loco_sos", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("frame_number", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("frame_offset", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("gp_count_info", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("gradient_info", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("lc_info", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("line_name", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("line_number", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("lm_count_info", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("ma_wrt_sig", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("mac_code", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("message_length", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("message_sequence", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("new_ma", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("next_sig_aspect", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("next_stn_comm", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("nms_system_id", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("onboard_kavach_identity", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("packet_message_length", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("packet_message_sequence", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("packet_name", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("receiver_identifier", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("ref_frame_num_tlm", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("ref_offset_int_tlm", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("ref_profile_id", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("req_shorten_ma", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("rfid_info_list", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("route_rfid_cnt", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("self_tin_list", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("sender_identifier", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("signal_ov", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("specific_protocol", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("speed_info", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("ssp_count_info", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("start_dist_to_loc_reset", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("stationary_kavach_id", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("stop_signal", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("sub_packet_length_tsrp", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("sub_packet_tsrp", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("sub_pkt_len_gp", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("sub_pkt_len_lc", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("sub_pkt_len_ma", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("sub_pkt_len_ssp", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("sub_pkt_len_tcp", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("sub_pkt_len_tsp", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("sub_pkt_len_tag", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("sub_pkt_type", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("sub_pkt_type_gp", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("sub_pkt_type_lc", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("sub_pkt_type_ssp", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("sub_pkt_type_tcp", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("sub_pkt_type_tsp", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("sub_pkt_type_tag", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("system_version", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("message_time", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("to_count_info", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("track_cond_cnt", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("track_cond_info", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("train_length_info_sts", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("train_section_type", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("trn_len_info_type", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("tsr_count", TSDataType.INT32));
        schemaList.add(new MeasurementSchema("tsr_info", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("tsr_status", TSDataType.TEXT));
        schemaList.add(new MeasurementSchema("type_of_signal", TSDataType.TEXT));
        
        return schemaList;
    }
    
    /**
     * Main method to replace your existing insertDataWithThreadsV4()
     * Call this from your controller
     */
    public void insertDataWithThreadsV4() throws InterruptedException {
        // Run 6000 RPS for 10 seconds (60,000 total requests)
        insert6000RequestsPerSecond(10);
    }
    
    /**
     * Alternative method with configurable duration
     */
    public void insertDataWithThreadsV4ForDuration(int durationSeconds) throws InterruptedException {
        insert6000RequestsPerSecond(durationSeconds);
    }
    
    /**
     * Method for different RPS approaches - you can expose these via controller if needed
     */
    public void runTokenBucketLoad(int durationSeconds) throws InterruptedException {
        insert6000RPSWithTokenBucket(durationSeconds);
    }
    
    public void runFixedRateLoad(int durationSeconds) throws InterruptedException {
        insert6000RPSFixedRate(durationSeconds);
    }
}
