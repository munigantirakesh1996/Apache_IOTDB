package com.example.apache_iotdb.service;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import javax.annotation.PreDestroy;

import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.session.Session;
import org.apache.iotdb.tsfile.file.metadata.enums.TSDataType;
import org.apache.iotdb.tsfile.write.record.Tablet;
import org.apache.iotdb.tsfile.write.schema.MeasurementSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class OptimizedIoTDBService {
    
    private static final Logger log = LoggerFactory.getLogger(OptimizedIoTDBService.class);
    
    // Configuration from application.properties
    @Value("${iotdb.host:localhost}")
    private String host;
    
    @Value("${iotdb.port:6667}")
    private int port;
    
    @Value("${iotdb.username:root}")
    private String username;
    
    @Value("${iotdb.password:root}")
    private String password;
    
    @Value("${iotdb.batch.size:1000}")
    private int batchSize;
    
    @Value("${iotdb.connection.pool.size:10}")
    private int connectionPoolSize;
    
    @Value("${iotdb.max.retry.attempts:3}")
    private int maxRetryAttempts;
    
    // Session pool for better performance
    private final List<Session> sessionPool = new ArrayList<>();
    private final Semaphore sessionSemaphore;
    private final ExecutorService executorService;
    private final List<MeasurementSchema> schemas = new ArrayList<>();
    
    // Performance tracking
    private final AtomicLong totalInserted = new AtomicLong(0);
    private final AtomicInteger failedOperations = new AtomicInteger(0);
    
    public OptimizedIoTDBService() {
        this.sessionSemaphore = new Semaphore(connectionPoolSize);
        this.executorService = Executors.newFixedThreadPool(50); // Reduced from 1000
        initSchemas();
        initializeSessionPool();
    }
    
    private void initSchemas() {
        // Initialize all 80 measurement schemas
        schemas.add(new MeasurementSchema("abs_loc_correction", TSDataType.INT32));
        schemas.add(new MeasurementSchema("abs_loc_reset", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("adj_line_cnt", TSDataType.INT32));
        schemas.add(new MeasurementSchema("adj_loc_dir", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("appr_stn_ilc_ibs_id", TSDataType.INT32));
        schemas.add(new MeasurementSchema("approaching_signal_distance", TSDataType.INT32));
        schemas.add(new MeasurementSchema("authority_type", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("authorized_speed", TSDataType.INT32));
        schemas.add(new MeasurementSchema("border_rfid_tag", TSDataType.INT32));
        schemas.add(new MeasurementSchema("classified_speed_info", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("crc", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("created_at", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("current_sig_aspect", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("message_date", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("dist_dup_tag", TSDataType.INT32));
        schemas.add(new MeasurementSchema("dst_loco_sos", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("frame_number", TSDataType.INT32));
        schemas.add(new MeasurementSchema("frame_offset", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("gp_count_info", TSDataType.INT32));
        schemas.add(new MeasurementSchema("gradient_info", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("lc_info", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("line_name", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("line_number", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("lm_count_info", TSDataType.INT32));
        schemas.add(new MeasurementSchema("ma_wrt_sig", TSDataType.INT32));
        schemas.add(new MeasurementSchema("mac_code", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("message_length", TSDataType.INT32));
        schemas.add(new MeasurementSchema("message_sequence", TSDataType.INT32));
        schemas.add(new MeasurementSchema("new_ma", TSDataType.INT32));
        schemas.add(new MeasurementSchema("next_sig_aspect", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("next_stn_comm", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("nms_system_id", TSDataType.INT32));
        schemas.add(new MeasurementSchema("onboard_kavach_identity", TSDataType.INT32));
        schemas.add(new MeasurementSchema("packet_message_length", TSDataType.INT32));
        schemas.add(new MeasurementSchema("packet_message_sequence", TSDataType.INT32));
        schemas.add(new MeasurementSchema("packet_name", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("receiver_identifier", TSDataType.INT32));
        schemas.add(new MeasurementSchema("ref_frame_num_tlm", TSDataType.INT32));
        schemas.add(new MeasurementSchema("ref_offset_int_tlm", TSDataType.INT32));
        schemas.add(new MeasurementSchema("ref_profile_id", TSDataType.INT32));
        schemas.add(new MeasurementSchema("req_shorten_ma", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("rfid_info_list", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("route_rfid_cnt", TSDataType.INT32));
        schemas.add(new MeasurementSchema("self_tin_list", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("sender_identifier", TSDataType.INT32));
        schemas.add(new MeasurementSchema("signal_ov", TSDataType.INT32));
        schemas.add(new MeasurementSchema("specific_protocol", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("speed_info", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("ssp_count_info", TSDataType.INT32));
        schemas.add(new MeasurementSchema("start_dist_to_loc_reset", TSDataType.INT32));
        schemas.add(new MeasurementSchema("stationary_kavach_id", TSDataType.INT32));
        schemas.add(new MeasurementSchema("stop_signal", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("sub_packet_length_tsrp", TSDataType.INT32));
        schemas.add(new MeasurementSchema("sub_packet_tsrp", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("sub_pkt_len_gp", TSDataType.INT32));
        schemas.add(new MeasurementSchema("sub_pkt_len_lc", TSDataType.INT32));
        schemas.add(new MeasurementSchema("sub_pkt_len_ma", TSDataType.INT32));
        schemas.add(new MeasurementSchema("sub_pkt_len_ssp", TSDataType.INT32));
        schemas.add(new MeasurementSchema("sub_pkt_len_tcp", TSDataType.INT32));
        schemas.add(new MeasurementSchema("sub_pkt_len_tsp", TSDataType.INT32));
        schemas.add(new MeasurementSchema("sub_pkt_len_tag", TSDataType.INT32));
        schemas.add(new MeasurementSchema("sub_pkt_type", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("sub_pkt_type_gp", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("sub_pkt_type_lc", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("sub_pkt_type_ssp", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("sub_pkt_type_tcp", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("sub_pkt_type_tsp", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("sub_pkt_type_tag", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("system_version", TSDataType.INT32));
        schemas.add(new MeasurementSchema("message_time", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("to_count_info", TSDataType.INT32));
        schemas.add(new MeasurementSchema("track_cond_cnt", TSDataType.INT32));
        schemas.add(new MeasurementSchema("track_cond_info", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("train_length_info_sts", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("train_section_type", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("trn_len_info_type", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("tsr_count", TSDataType.INT32));
        schemas.add(new MeasurementSchema("tsr_info", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("tsr_status", TSDataType.TEXT));
        schemas.add(new MeasurementSchema("type_of_signal", TSDataType.TEXT));
    }
    
    private void initializeSessionPool() {
        try {
            for (int i = 0; i < connectionPoolSize; i++) {
                Session session = new Session(host, port, username, password);
                session.open();
                sessionPool.add(session);
                log.info("Initialized session {}/{}", i + 1, connectionPoolSize);
            }
            log.info("Session pool initialized with {} sessions", connectionPoolSize);
        } catch (Exception e) {
            log.error("Failed to initialize session pool: {}", e.getMessage(), e);
        }
    }
    
    private Session getSession() throws InterruptedException {
        if (sessionPool.isEmpty()) {
            log.error("Session pool is empty! Cannot get session.");
            throw new RuntimeException("Session pool is empty");
        }
        
        sessionSemaphore.acquire();
        try {
            return sessionPool.get(ThreadLocalRandom.current().nextInt(sessionPool.size()));
        } catch (Exception e) {
            sessionSemaphore.release();
            throw e;
        }
    }
    
    private void releaseSession() {
        sessionSemaphore.release();
    }
    
    /**
     * Optimized method to insert 6000 records efficiently
     */
    public void insert6000RecordsOptimized() throws InterruptedException {
        long startTime = System.currentTimeMillis();
        int totalRecords = 6000;
        int recordsPerBatch = Math.min(batchSize, 100); // Smaller batches for better performance
        int numBatches = (totalRecords + recordsPerBatch - 1) / recordsPerBatch;
        
        log.info("Starting optimized insertion of {} records in {} batches of {} records each", 
                totalRecords, numBatches, recordsPerBatch);
        
        CountDownLatch latch = new CountDownLatch(numBatches);
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failureCount = new AtomicInteger(0);
        
        for (int batchIndex = 0; batchIndex < numBatches; batchIndex++) {
            final int currentBatch = batchIndex;
            final int startRecord = batchIndex * recordsPerBatch;
            final int endRecord = Math.min(startRecord + recordsPerBatch, totalRecords);
            
            executorService.submit(() -> {
                Session session = null;
                try {
                    session = getSession();
                    insertBatch(session, startRecord, endRecord, currentBatch);
                    successCount.incrementAndGet();
                } catch (Exception e) {
                    failureCount.incrementAndGet();
                    log.error("Batch {} failed: {}", currentBatch, e.getMessage());
                } finally {
                    if (session != null) {
                        releaseSession();
                    }
                    latch.countDown();
                }
            });
        }
        
        // Wait for all batches to complete with timeout
        boolean completed = latch.await(120, TimeUnit.SECONDS); // 2 minutes timeout
        
        long duration = System.currentTimeMillis() - startTime;
        
        if (completed) {
            log.info("Successfully inserted {} records in {} ms. Success: {}, Failed: {}", 
                    totalRecords, duration, successCount.get(), failureCount.get());
        } else {
            log.warn("Insertion timed out after {} ms. Success: {}, Failed: {}", 
                    duration, successCount.get(), failureCount.get());
        }
    }
    
    private void insertBatch(Session session, int startRecord, int endRecord, int batchIndex) 
            throws IoTDBConnectionException, StatementExecutionException {
        
        int batchSize = endRecord - startRecord;
        String devicePath = "root.db.Kavach.TrainRRI.Train_1";
        long baseTime = System.currentTimeMillis();
        
        // Create tablet for batch
        Tablet tablet = new Tablet(devicePath, schemas, batchSize);
        
        // Populate tablet with data
        for (int i = 0; i < batchSize; i++) {
            int recordIndex = startRecord + i;
            int rowIndex = tablet.rowSize++;
            
            tablet.addTimestamp(rowIndex, baseTime + recordIndex);
            
            // Add all measurements with optimized data generation
            tablet.addValue("abs_loc_correction", rowIndex, recordIndex % 100);
            tablet.addValue("abs_loc_reset", rowIndex, (recordIndex % 2 == 0) ? "Y" : "N");
            tablet.addValue("adj_line_cnt", rowIndex, recordIndex % 10);
            tablet.addValue("adj_loc_dir", rowIndex, "Dir" + (recordIndex % 2));
            tablet.addValue("appr_stn_ilc_ibs_id", rowIndex, recordIndex % 1000);
            tablet.addValue("approaching_signal_distance", rowIndex, 100 + (recordIndex % 500));
            tablet.addValue("authority_type", rowIndex, "Type" + (recordIndex % 3));
            tablet.addValue("authorized_speed", rowIndex, 50 + (recordIndex % 150));
            tablet.addValue("border_rfid_tag", rowIndex, recordIndex % 10000);
            tablet.addValue("classified_speed_info", rowIndex, "SpeedClass" + (recordIndex % 5));
            tablet.addValue("crc", rowIndex, "CRC" + recordIndex);
            tablet.addValue("created_at", rowIndex, "2025-09-28T10:30:" + String.format("%02d", recordIndex % 60));
            tablet.addValue("current_sig_aspect", rowIndex, "Aspect" + (recordIndex % 4));
            tablet.addValue("message_date", rowIndex, "2025-09-28");
            tablet.addValue("dist_dup_tag", rowIndex, recordIndex % 200);
            tablet.addValue("dst_loco_sos", rowIndex, (recordIndex % 2 == 0) ? "SOS_ON" : "SOS_OFF");
            tablet.addValue("frame_number", rowIndex, recordIndex);
            tablet.addValue("frame_offset", rowIndex, "Offset" + (recordIndex % 10));
            tablet.addValue("gp_count_info", rowIndex, recordIndex % 50);
            tablet.addValue("gradient_info", rowIndex, "Gradient" + (recordIndex % 6));
            tablet.addValue("lc_info", rowIndex, "LC" + (recordIndex % 8));
            tablet.addValue("line_name", rowIndex, "Line" + (recordIndex % 10));
            tablet.addValue("line_number", rowIndex, "L" + (recordIndex % 100));
            tablet.addValue("lm_count_info", rowIndex, recordIndex % 20);
            tablet.addValue("ma_wrt_sig", rowIndex, 200 + (recordIndex % 300));
            tablet.addValue("mac_code", rowIndex, "MAC" + recordIndex);
            tablet.addValue("message_length", rowIndex, 100 + (recordIndex % 50));
            tablet.addValue("message_sequence", rowIndex, recordIndex);
            tablet.addValue("new_ma", rowIndex, 300 + (recordIndex % 200));
            tablet.addValue("next_sig_aspect", rowIndex, "NextAspect" + (recordIndex % 4));
            tablet.addValue("next_stn_comm", rowIndex, "Comm" + (recordIndex % 5));
            tablet.addValue("nms_system_id", rowIndex, recordIndex % 1000);
            tablet.addValue("onboard_kavach_identity", rowIndex, 1000 + (recordIndex % 1000));
            tablet.addValue("packet_message_length", rowIndex, 50 + (recordIndex % 50));
            tablet.addValue("packet_message_sequence", rowIndex, recordIndex % 100);
            tablet.addValue("packet_name", rowIndex, "Packet" + recordIndex);
            tablet.addValue("receiver_identifier", rowIndex, 2000 + (recordIndex % 1000));
            tablet.addValue("ref_frame_num_tlm", rowIndex, recordIndex % 500);
            tablet.addValue("ref_offset_int_tlm", rowIndex, recordIndex % 100);
            tablet.addValue("ref_profile_id", rowIndex, recordIndex % 200);
            tablet.addValue("req_shorten_ma", rowIndex, (recordIndex % 2 == 0) ? "YES" : "NO");
            tablet.addValue("rfid_info_list", rowIndex, "RFIDList" + recordIndex);
            tablet.addValue("route_rfid_cnt", rowIndex, recordIndex % 30);
            tablet.addValue("self_tin_list", rowIndex, "TIN" + recordIndex);
            tablet.addValue("sender_identifier", rowIndex, 3000 + (recordIndex % 1000));
            tablet.addValue("signal_ov", rowIndex, recordIndex % 100);
            tablet.addValue("specific_protocol", rowIndex, "Protocol" + (recordIndex % 3));
            tablet.addValue("speed_info", rowIndex, "Speed" + (recordIndex % 10));
            tablet.addValue("ssp_count_info", rowIndex, recordIndex % 40);
            tablet.addValue("start_dist_to_loc_reset", rowIndex, 50 + (recordIndex % 200));
            tablet.addValue("stationary_kavach_id", rowIndex, 4000 + (recordIndex % 1000));
            tablet.addValue("stop_signal", rowIndex, (recordIndex % 2 == 0) ? "STOP" : "GO");
            tablet.addValue("sub_packet_length_tsrp", rowIndex, 20 + (recordIndex % 30));
            tablet.addValue("sub_packet_tsrp", rowIndex, "TSRP" + recordIndex);
            tablet.addValue("sub_pkt_len_gp", rowIndex, 10 + (recordIndex % 20));
            tablet.addValue("sub_pkt_len_lc", rowIndex, 15 + (recordIndex % 25));
            tablet.addValue("sub_pkt_len_ma", rowIndex, 25 + (recordIndex % 25));
            tablet.addValue("sub_pkt_len_ssp", rowIndex, 30 + (recordIndex % 20));
            tablet.addValue("sub_pkt_len_tcp", rowIndex, 35 + (recordIndex % 25));
            tablet.addValue("sub_pkt_len_tsp", rowIndex, 40 + (recordIndex % 20));
            tablet.addValue("sub_pkt_len_tag", rowIndex, 45 + (recordIndex % 25));
            tablet.addValue("sub_pkt_type", rowIndex, "Type" + (recordIndex % 5));
            tablet.addValue("sub_pkt_type_gp", rowIndex, "GPType" + (recordIndex % 5));
            tablet.addValue("sub_pkt_type_lc", rowIndex, "LCType" + (recordIndex % 5));
            tablet.addValue("sub_pkt_type_ssp", rowIndex, "SSPType" + (recordIndex % 5));
            tablet.addValue("sub_pkt_type_tcp", rowIndex, "TCPType" + (recordIndex % 5));
            tablet.addValue("sub_pkt_type_tsp", rowIndex, "TSPType" + (recordIndex % 5));
            tablet.addValue("sub_pkt_type_tag", rowIndex, "TagType" + (recordIndex % 5));
            tablet.addValue("system_version", rowIndex, 1 + (recordIndex % 10));
            tablet.addValue("message_time", rowIndex, "10:30:" + String.format("%02d", recordIndex % 60));
            tablet.addValue("to_count_info", rowIndex, recordIndex % 15);
            tablet.addValue("track_cond_cnt", rowIndex, recordIndex % 25);
            tablet.addValue("track_cond_info", rowIndex, "TrackCond" + recordIndex);
            tablet.addValue("train_length_info_sts", rowIndex, "LengthSTS" + (recordIndex % 3));
            tablet.addValue("train_section_type", rowIndex, "Section" + (recordIndex % 4));
            tablet.addValue("trn_len_info_type", rowIndex, "LenType" + (recordIndex % 3));
            tablet.addValue("tsr_count", rowIndex, recordIndex % 20);
            tablet.addValue("tsr_info", rowIndex, "TSR" + recordIndex);
            tablet.addValue("tsr_status", rowIndex, (recordIndex % 2 == 0) ? "ACTIVE" : "INACTIVE");
            tablet.addValue("type_of_signal", rowIndex, "SignalType" + (recordIndex % 3));
        }
        
        // Insert the batch
        session.insertTablet(tablet);
        totalInserted.addAndGet(batchSize);
        
        log.debug("Batch {} completed: inserted {} records", batchIndex, batchSize);
    }
    
    /**
     * Verify inserted data
     */
    public void verifyInsertedData() {
        try {
            Session session = getSession();
            long baseTime = System.currentTimeMillis() - 300000; // 5 minutes ago
            String sql = "SELECT COUNT(*) FROM root.db.Kavach.TrainRRI.Train_1 WHERE time >= " + baseTime;
            
            SessionDataSet dataSet = session.executeQueryStatement(sql);
            if (dataSet.hasNext()) {
                long count = dataSet.next().getFields().get(0).getLongV();
                log.info("Verified: {} records found in database", count);
            }
            dataSet.close();
            releaseSession();
        } catch (Exception e) {
            log.error("Error verifying data: {}", e.getMessage(), e);
        }
    }
    
    /**
     * Get the actual count of records in IoTDB for a specific device
     */
    public long getRecordCount(String devicePath) {
        Session session = null;
        try {
            // Create a new session instead of using pool to avoid deadlock
            session = new Session(host, port, username, password);
            session.open();
            
            String countQuery = "SELECT COUNT(*) FROM " + devicePath;
            SessionDataSet dataSet = session.executeQueryStatement(countQuery);
            
            long count = 0;
            if (dataSet.hasNext()) {
                count = dataSet.next().getFields().get(0).getLongV();
            }
            
            dataSet.close();
            return count;
            
        } catch (Exception e) {
            log.error("Failed to get record count for device {}: {}", devicePath, e.getMessage());
            return -1;
        } finally {
            if (session != null) {
                try {
                    session.close();
                } catch (Exception e) {
                    log.warn("Error closing session: {}", e.getMessage());
                }
            }
        }
    }
    
    /**
     * Execute an INSERT statement
     */
    public void executeInsert(String insertSql) {
        Session session = null;
        try {
            // Create a new session instead of using pool to avoid deadlock
            session = new Session(host, port, username, password);
            session.open();
            
            session.executeNonQueryStatement(insertSql);
            totalInserted.incrementAndGet();
            log.debug("Successfully executed insert: {}", insertSql);
            
        } catch (Exception e) {
            failedOperations.incrementAndGet();
            log.error("Failed to execute insert: {} - Error: {}", insertSql, e.getMessage(), e);
            // Don't throw exception - just log and continue
            // This prevents one bad record from stopping the entire batch
        } finally {
            if (session != null) {
                try {
                    session.close();
                } catch (Exception e) {
                    log.warn("Error closing session: {}", e.getMessage());
                }
            }
        }
    }
    
    /**
     * Bulk insert Kafka messages using true batch processing (500 records at a time)
     * This approach uses tablet API for better performance
     */
    public int insertKafkaMessagesBulk(List<com.example.apache_iotdb.model.KafkaMessage> messages) {
        if (messages == null || messages.isEmpty()) {
            return 0;
        }
        
        Session session = null;
        int successCount = 0;
        
        try {
            // Create a new session for this bulk operation
            session = new Session(host, port, username, password);
            session.open();
            
            // Use true batch processing - create tablet with all messages
            String devicePath = "root.db.Kavach.TrainRRI." + messages.get(0).getDeviceId();
            int batchSize = messages.size();
            
            // Create tablet for batch insert
            Tablet tablet = new Tablet(devicePath, schemas, batchSize);
            
            // Populate tablet with all messages
            for (int i = 0; i < messages.size(); i++) {
                com.example.apache_iotdb.model.KafkaMessage message = messages.get(i);
                int rowIndex = i;
                
                // Set timestamp
                tablet.addTimestamp(rowIndex, message.getTimestamp());
                
                // Add measurements in the same order as schemas
                for (MeasurementSchema schema : schemas) {
                    String measurementName = schema.getMeasurementId();
                    Object value = message.getMeasurements().get(measurementName);
                    
                    if (value != null) {
                        try {
                            // Convert value to appropriate type based on schema
                            switch (schema.getType()) {
                                case INT32:
                                    if (value instanceof Number) {
                                        tablet.addValue(measurementName, rowIndex, ((Number) value).intValue());
                                    } else if (value instanceof String) {
                                        tablet.addValue(measurementName, rowIndex, Integer.parseInt((String) value));
                                    }
                                    break;
                                case TEXT:
                                    tablet.addValue(measurementName, rowIndex, value.toString());
                                    break;
                                case INT64:
                                    if (value instanceof Number) {
                                        tablet.addValue(measurementName, rowIndex, ((Number) value).longValue());
                                    } else if (value instanceof String) {
                                        tablet.addValue(measurementName, rowIndex, Long.parseLong((String) value));
                                    }
                                    break;
                                case FLOAT:
                                    if (value instanceof Number) {
                                        tablet.addValue(measurementName, rowIndex, ((Number) value).floatValue());
                                    } else if (value instanceof String) {
                                        tablet.addValue(measurementName, rowIndex, Float.parseFloat((String) value));
                                    }
                                    break;
                                case DOUBLE:
                                    if (value instanceof Number) {
                                        tablet.addValue(measurementName, rowIndex, ((Number) value).doubleValue());
                                    } else if (value instanceof String) {
                                        tablet.addValue(measurementName, rowIndex, Double.parseDouble((String) value));
                                    }
                                    break;
                                case BOOLEAN:
                                    if (value instanceof Boolean) {
                                        tablet.addValue(measurementName, rowIndex, (Boolean) value);
                                    } else if (value instanceof String) {
                                        tablet.addValue(measurementName, rowIndex, Boolean.parseBoolean((String) value));
                                    }
                                    break;
                                default:
                                    tablet.addValue(measurementName, rowIndex, value.toString());
                                    break;
                            }
                        } catch (Exception e) {
                            log.warn("Failed to add value for measurement {}: {}", measurementName, e.getMessage());
                            // Add null value to maintain tablet structure
                            tablet.addValue(measurementName, rowIndex, null);
                        }
                    } else {
                        // Add null value to maintain tablet structure
                        tablet.addValue(measurementName, rowIndex, null);
                    }
                }
            }
            
            // Set row size
            tablet.rowSize = batchSize;
            
            // Insert the entire batch at once
            session.insertTablet(tablet);
            successCount = batchSize;
            
            totalInserted.addAndGet(successCount);
            log.info("Successfully bulk inserted {} Kafka messages using true batch processing", successCount);
            
        } catch (Exception e) {
            failedOperations.incrementAndGet();
            log.error("Failed to bulk insert Kafka messages: {}", e.getMessage(), e);
            // Return 0 to indicate complete failure
            successCount = 0;
        } finally {
            if (session != null) {
                try {
                    session.close();
                } catch (Exception e) {
                    log.warn("Error closing session: {}", e.getMessage());
                }
            }
        }
        
        return successCount;
    }
    
    /**
     * Insert a single Kafka message using session
     */
    private void insertSingleKafkaMessage(Session session, com.example.apache_iotdb.model.KafkaMessage message) 
            throws Exception {
        
        String devicePath = "root.db.Kavach.TrainRRI." + message.getDeviceId();
        
        // Create a simple tablet for single record
        Tablet tablet = new Tablet(devicePath, schemas, 1);
        int rowIndex = 0;
        
        // Set timestamp
        tablet.addTimestamp(rowIndex, message.getTimestamp());
        
        // Add measurements in the same order as schemas
        for (MeasurementSchema schema : schemas) {
            String measurementName = schema.getMeasurementId();
            Object value = message.getMeasurements().get(measurementName);
            
            if (value != null) {
                try {
                    // Convert value to appropriate type based on schema
                    switch (schema.getType()) {
                        case INT32:
                            if (value instanceof Number) {
                                tablet.addValue(measurementName, rowIndex, ((Number) value).intValue());
                            } else if (value instanceof String) {
                                tablet.addValue(measurementName, rowIndex, Integer.parseInt((String) value));
                            }
                            break;
                        case TEXT:
                            tablet.addValue(measurementName, rowIndex, value.toString());
                            break;
                        case INT64:
                            if (value instanceof Number) {
                                tablet.addValue(measurementName, rowIndex, ((Number) value).longValue());
                            } else if (value instanceof String) {
                                tablet.addValue(measurementName, rowIndex, Long.parseLong((String) value));
                            }
                            break;
                        case FLOAT:
                            if (value instanceof Number) {
                                tablet.addValue(measurementName, rowIndex, ((Number) value).floatValue());
                            } else if (value instanceof String) {
                                tablet.addValue(measurementName, rowIndex, Float.parseFloat((String) value));
                            }
                            break;
                        case DOUBLE:
                            if (value instanceof Number) {
                                tablet.addValue(measurementName, rowIndex, ((Number) value).doubleValue());
                            } else if (value instanceof String) {
                                tablet.addValue(measurementName, rowIndex, Double.parseDouble((String) value));
                            }
                            break;
                        case BOOLEAN:
                            if (value instanceof Boolean) {
                                tablet.addValue(measurementName, rowIndex, (Boolean) value);
                            } else if (value instanceof String) {
                                tablet.addValue(measurementName, rowIndex, Boolean.parseBoolean((String) value));
                            }
                            break;
                        default:
                            tablet.addValue(measurementName, rowIndex, value.toString());
                            break;
                    }
                } catch (Exception e) {
                    log.warn("Failed to add value for measurement {}: {}", measurementName, e.getMessage());
                    // Add null value to maintain tablet structure
                    tablet.addValue(measurementName, rowIndex, null);
                }
            } else {
                // Add null value to maintain tablet structure
                tablet.addValue(measurementName, rowIndex, null);
            }
        }
        
        // Set row size
        tablet.rowSize = 1;
        
        // Insert the tablet
        session.insertTablet(tablet);
    }
    
    @PreDestroy
    public void shutdown() {
        log.info("Shutting down OptimizedIoTDBService...");
        executorService.shutdown();
        try {
            if (!executorService.awaitTermination(30, TimeUnit.SECONDS)) {
                executorService.shutdownNow();
            }
        } catch (InterruptedException e) {
            executorService.shutdownNow();
        }
        
        // Close all sessions
        for (Session session : sessionPool) {
            try {
                session.close();
            } catch (Exception e) {
                log.error("Error closing session: {}", e.getMessage());
            }
        }
        log.info("Service shutdown complete. Total inserted: {}, Failed operations: {}", 
                totalInserted.get(), failedOperations.get());
    }
}
