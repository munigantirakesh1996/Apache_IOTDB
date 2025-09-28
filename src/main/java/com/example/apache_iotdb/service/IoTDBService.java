package com.example.apache_iotdb.service;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.session.Session;
import org.apache.iotdb.tsfile.file.metadata.enums.TSDataType;
import org.apache.iotdb.tsfile.utils.Binary;
import org.apache.iotdb.tsfile.write.record.Tablet;
import org.apache.iotdb.tsfile.write.schema.MeasurementSchema;
import org.springframework.stereotype.Service;

import com.example.apache_iotdb.model.QueryResponse;

import lombok.extern.slf4j.Slf4j;

// @Service
// @Slf4j
// public class IoTDBService {

    // private Session session;
    // private final List<MeasurementSchema> schemas = new ArrayList<>();

    // public IoTDBService() {
    //     initSchemas();
    //     try {
    //         session = new Session("localhost", 6667, "root", "root");
    //         session.open();
    //         log.info("Connected to IoTDB successfully.");
    //     } catch (IoTDBConnectionException e) {
    //         log.error("Failed to initialize IoTDB session: {}", e.getMessage(), e);
    //         session = null; // Absorb error, do not throw
    //     }
    // }

    // private void initSchemas() {
    //     schemas.add(new MeasurementSchema("abs_loc_correction", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("abs_loc_reset", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("adj_line_cnt", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("adj_loc_dir", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("appr_stn_ilc_ibs_id", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("approaching_signal_distance", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("authority_type", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("authorized_speed", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("border_rfid_tag", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("classified_speed_info", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("crc", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("created_at", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("current_sig_aspect", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("message_date", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("dist_dup_tag", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("dst_loco_sos", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("frame_number", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("frame_offset", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("gp_count_info", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("gradient_info", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("lc_info", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("line_name", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("line_number", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("lm_count_info", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("ma_wrt_sig", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("mac_code", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("message_length", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("message_sequence", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("new_ma", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("next_sig_aspect", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("next_stn_comm", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("nms_system_id", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("onboard_kavach_identity", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("packet_message_length", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("packet_message_sequence", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("packet_name", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("receiver_identifier", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("ref_frame_num_tlm", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("ref_offset_int_tlm", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("ref_profile_id", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("req_shorten_ma", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("rfid_info_list", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("route_rfid_cnt", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("self_tin_list", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("sender_identifier", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("signal_ov", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("specific_protocol", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("speed_info", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("ssp_count_info", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("start_dist_to_loc_reset", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("stationary_kavach_id", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("stop_signal", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("sub_packet_length_tsrp", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("sub_packet_tsrp", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("sub_pkt_len_gp", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("sub_pkt_len_lc", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("sub_pkt_len_ma", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("sub_pkt_len_ssp", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("sub_pkt_len_tcp", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("sub_pkt_len_tsp", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("sub_pkt_len_tag", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("sub_pkt_type", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("sub_pkt_type_gp", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("sub_pkt_type_lc", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("sub_pkt_type_ssp", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("sub_pkt_type_tcp", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("sub_pkt_type_tsp", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("sub_pkt_type_tag", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("system_version", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("message_time", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("to_count_info", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("track_cond_cnt", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("track_cond_info", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("train_length_info_sts", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("train_section_type", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("trn_len_info_type", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("tsr_count", TSDataType.INT32));
    //     schemas.add(new MeasurementSchema("tsr_info", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("tsr_status", TSDataType.TEXT));
    //     schemas.add(new MeasurementSchema("type_of_signal", TSDataType.TEXT));
    // }

    // public void insertDataForDevices() throws InterruptedException {
    //     if (session == null) {
    //         log.warn("IoTDB session is not initialized. Data insertion skipped.");
    //         return;
    //     }

    //     int numThreads = 1; // Simplified to single thread for debugging
    //     ExecutorService executor = Executors.newFixedThreadPool(numThreads);
    //     long baseTime = System.currentTimeMillis(); // Current time: ~1695765900000 (07:45 AM IST)
    //     long startTime = System.currentTimeMillis();

    //     for (int i = 0; i < 1; i++) {
    //         final int deviceId = i + 1;
    //         final int index = i;
    //         executor.submit(() -> {
    //             try {
    //                 String devicePath = "root.db.Kavach.TrainRRI.Train_" + deviceId;
    //                 // Create device with template (if not already created)
    //                 // session.executeNonQueryStatement("CREATE DEVICE " + devicePath + " USING SCHEMA TEMPLATE kavach_event_template");

    //                 Tablet tablet = new Tablet(devicePath, schemas, 1);
    //                 tablet.timestamps[0] = baseTime + (index % 500); // Current time with offset

    //                 // Populate values
    //                 for (int j = 0; j < schemas.size(); j++) {
    //                     switch (j) {
    //                         case 0: ((int[])tablet.values[j])[0] = deviceId % 100; break; // abs_loc_correction
    //                         case 1: ((Binary[])tablet.values[j])[0] = Binary.valueOf((deviceId % 2 == 0) ? "Y" : "N"); break; // abs_loc_reset
    //                         case 2: ((int[])tablet.values[j])[0] = deviceId % 10; break; // adj_line_cnt
    //                         case 3: ((Binary[])tablet.values[j])[0] = Binary.valueOf("Dir" + (deviceId % 2)); break; // adj_loc_dir
    //                         case 4: ((int[])tablet.values[j])[0] = deviceId % 1000; break; // appr_stn_ilc_ibs_id
    //                         case 5: ((int[])tablet.values[j])[0] = deviceId % 200; break; // approaching_signal_distance
    //                         case 6: ((Binary[])tablet.values[j])[0] = Binary.valueOf("Type" + (deviceId % 3)); break; // authority_type
    //                         case 7: ((int[])tablet.values[j])[0] = deviceId % 120; break; // authorized_speed
    //                         case 8: ((int[])tablet.values[j])[0] = deviceId % 50; break; // border_rfid_tag
    //                         case 9: ((Binary[])tablet.values[j])[0] = Binary.valueOf("SpeedInfo" + deviceId); break; // classified_speed_info
    //                         case 10: ((Binary[])tablet.values[j])[0] = Binary.valueOf("CRC" + (deviceId % 10)); break; // crc
    //                         case 11: ((Binary[])tablet.values[j])[0] = Binary.valueOf("2025-09-27"); break; // created_at
    //                         case 12: ((Binary[])tablet.values[j])[0] = Binary.valueOf("Green"); break; // current_sig_aspect
    //                         case 13: ((Binary[])tablet.values[j])[0] = Binary.valueOf("2025-09-27"); break; // message_date
    //                         case 14: ((int[])tablet.values[j])[0] = deviceId % 20; break; // dist_dup_tag
    //                         case 15: ((Binary[])tablet.values[j])[0] = Binary.valueOf("SOS" + (deviceId % 2)); break; // dst_loco_sos
    //                         case 16: ((int[])tablet.values[j])[0] = deviceId % 100; break; // frame_number
    //                         case 17: ((Binary[])tablet.values[j])[0] = Binary.valueOf("Offset" + (deviceId % 2)); break; // frame_offset
    //                         case 18: ((int[])tablet.values[j])[0] = deviceId % 15; break; // gp_count_info
    //                         case 19: ((Binary[])tablet.values[j])[0] = Binary.valueOf("Gradient" + deviceId); break; // gradient_info
    //                         case 20: ((Binary[])tablet.values[j])[0] = Binary.valueOf("LCInfo" + deviceId); break; // lc_info
    //                         case 21: ((Binary[])tablet.values[j])[0] = Binary.valueOf("Line" + (deviceId % 5)); break; // line_name
    //                         case 22: ((Binary[])tablet.values[j])[0] = Binary.valueOf("LN" + (deviceId % 10)); break; // line_number
    //                         case 23: ((int[])tablet.values[j])[0] = deviceId % 25; break; // lm_count_info
    //                         case 24: ((int[])tablet.values[j])[0] = deviceId % 30; break; // ma_wrt_sig
    //                         case 25: ((Binary[])tablet.values[j])[0] = Binary.valueOf("MAC" + deviceId); break; // mac_code
    //                         case 26: ((int[])tablet.values[j])[0] = deviceId % 50; break; // message_length
    //                         case 27: ((int[])tablet.values[j])[0] = deviceId % 40; break; // message_sequence
    //                         case 28: ((int[])tablet.values[j])[0] = deviceId % 60; break; // new_ma
    //                         case 29: ((Binary[])tablet.values[j])[0] = Binary.valueOf("NextGreen"); break; // next_sig_aspect
    //                         case 30: ((Binary[])tablet.values[j])[0] = Binary.valueOf((deviceId % 2 == 0) ? "Y" : "N"); break; // next_stn_comm
    //                         case 31: ((int[])tablet.values[j])[0] = deviceId % 10; break; // nms_system_id
    //                         case 32: ((int[])tablet.values[j])[0] = deviceId % 100; break; // onboard_kavach_identity
    //                         case 33: ((int[])tablet.values[j])[0] = deviceId % 70; break; // packet_message_length
    //                         case 34: ((int[])tablet.values[j])[0] = deviceId % 80; break; // packet_message_sequence
    //                         case 35: ((Binary[])tablet.values[j])[0] = Binary.valueOf("Packet" + deviceId); break; // packet_name
    //                         case 36: ((int[])tablet.values[j])[0] = deviceId % 90; break; // receiver_identifier
    //                         case 37: ((int[])tablet.values[j])[0] = deviceId % 110; break; // ref_frame_num_tlm
    //                         case 38: ((int[])tablet.values[j])[0] = deviceId % 120; break; // ref_offset_int_tlm
    //                         case 39: ((int[])tablet.values[j])[0] = deviceId % 130; break; // ref_profile_id
    //                         case 40: ((Binary[])tablet.values[j])[0] = Binary.valueOf((deviceId % 2 == 0) ? "Y" : "N"); break; // req_shorten_ma
    //                         case 41: ((Binary[])tablet.values[j])[0] = Binary.valueOf("RFID" + deviceId); break; // rfid_info_list
    //                         case 42: ((int[])tablet.values[j])[0] = deviceId % 140; break; // route_rfid_cnt
    //                         case 43: ((Binary[])tablet.values[j])[0] = Binary.valueOf("TinList" + deviceId); break; // self_tin_list
    //                         case 44: ((int[])tablet.values[j])[0] = deviceId % 150; break; // sender_identifier
    //                         case 45: ((int[])tablet.values[j])[0] = deviceId % 160; break; // signal_ov
    //                         case 46: ((Binary[])tablet.values[j])[0] = Binary.valueOf("Proto" + (deviceId % 2)); break; // specific_protocol
    //                         case 47: ((Binary[])tablet.values[j])[0] = Binary.valueOf("Speed" + deviceId); break; // speed_info
    //                         case 48: ((int[])tablet.values[j])[0] = deviceId % 170; break; // ssp_count_info
    //                         case 49: ((int[])tablet.values[j])[0] = deviceId % 180; break; // start_dist_to_loc_reset
    //                         case 50: ((int[])tablet.values[j])[0] = deviceId % 190; break; // stationary_kavach_id
    //                         case 51: ((Binary[])tablet.values[j])[0] = Binary.valueOf("Stop" + deviceId); break; // stop_signal
    //                         case 52: ((int[])tablet.values[j])[0] = deviceId % 200; break; // sub_packet_length_tsrp
    //                         case 53: ((Binary[])tablet.values[j])[0] = Binary.valueOf("TSRP" + (deviceId % 2)); break; // sub_packet_tsrp
    //                         case 54: ((int[])tablet.values[j])[0] = deviceId % 210; break; // sub_pkt_len_gp
    //                         case 55: ((int[])tablet.values[j])[0] = deviceId % 220; break; // sub_pkt_len_lc
    //                         case 56: ((int[])tablet.values[j])[0] = deviceId % 230; break; // sub_pkt_len_ma
    //                         case 57: ((int[])tablet.values[j])[0] = deviceId % 240; break; // sub_pkt_len_ssp
    //                         case 58: ((int[])tablet.values[j])[0] = deviceId % 250; break; // sub_pkt_len_tcp
    //                         case 59: ((int[])tablet.values[j])[0] = deviceId % 260; break; // sub_pkt_len_tsp
    //                         case 60: ((int[])tablet.values[j])[0] = deviceId % 270; break; // sub_pkt_len_tag
    //                         case 61: ((Binary[])tablet.values[j])[0] = Binary.valueOf("Type" + (deviceId % 3)); break; // sub_pkt_type
    //                         case 62: ((Binary[])tablet.values[j])[0] = Binary.valueOf("GP" + (deviceId % 2)); break; // sub_pkt_type_gp
    //                         case 63: ((Binary[])tablet.values[j])[0] = Binary.valueOf("LC" + (deviceId % 2)); break; // sub_pkt_type_lc
    //                         case 64: ((Binary[])tablet.values[j])[0] = Binary.valueOf("SSP" + (deviceId % 2)); break; // sub_pkt_type_ssp
    //                         case 65: ((Binary[])tablet.values[j])[0] = Binary.valueOf("TCP" + (deviceId % 2)); break; // sub_pkt_type_tcp
    //                         case 66: ((Binary[])tablet.values[j])[0] = Binary.valueOf("TSP" + (deviceId % 2)); break; // sub_pkt_type_tsp
    //                         case 67: ((Binary[])tablet.values[j])[0] = Binary.valueOf("Tag" + (deviceId % 2)); break; // sub_pkt_type_tag
    //                         case 68: ((int[])tablet.values[j])[0] = deviceId % 280; break; // system_version
    //                         case 69: ((Binary[])tablet.values[j])[0] = Binary.valueOf("00:22:00"); break; // message_time
    //                         case 70: ((int[])tablet.values[j])[0] = deviceId % 290; break; // to_count_info
    //                         case 71: ((int[])tablet.values[j])[0] = deviceId % 300; break; // track_cond_cnt
    //                         case 72: ((Binary[])tablet.values[j])[0] = Binary.valueOf("Cond" + deviceId); break; // track_cond_info
    //                         case 73: ((Binary[])tablet.values[j])[0] = Binary.valueOf((deviceId % 2 == 0) ? "Y" : "N"); break; // train_length_info_sts
    //                         case 74: ((Binary[])tablet.values[j])[0] = Binary.valueOf("Section" + (deviceId % 2)); break; // train_section_type
    //                         case 75: ((Binary[])tablet.values[j])[0] = Binary.valueOf((deviceId % 2 == 0) ? "A" : "B"); break; // trn_len_info_type
    //                         case 76: ((int[])tablet.values[j])[0] = deviceId % 310; break; // tsr_count
    //                         case 77: ((Binary[])tablet.values[j])[0] = Binary.valueOf("TSR" + deviceId); break; // tsr_info
    //                         case 78: ((Binary[])tablet.values[j])[0] = Binary.valueOf("Status" + (deviceId % 2)); break; // tsr_status
    //                         case 79: ((Binary[])tablet.values[j])[0] = Binary.valueOf("Signal" + (deviceId % 3)); break; // type_of_signal
    //                     }
    //                 }

    //                 session.insertTablet(tablet);
    //                 session.executeNonQueryStatement("FLUSH");
    //             } catch (IoTDBConnectionException | StatementExecutionException e) {
    //                 log.error("Error inserting data for device {}: {}", deviceId, e.getMessage(), e);
    //             } catch (Exception e) {
    //                 log.error("Unexpected error for device {}: {}", deviceId, e.getMessage(), e);
    //             }
    //         });
    //     }

    //     executor.shutdown();
    //     executor.awaitTermination(2, TimeUnit.SECONDS);
    //     // session.synchronize(); // Removed: Session does not have synchronize() method

    //     long endTimeExec = System.currentTimeMillis();
    //     long duration = endTimeExec - startTime;
    //     log.info("Inserted 6000 messages from 6000 devices in {} ms.", duration);
    //     if (duration >= 1000) {
    //         log.warn("Insertion took {} ms, exceeding 1 second target.", duration);
    //     }

    //     // Query to verify insertion
    //     queryInsertedData(baseTime);
    // }

    // public void insertDataForDevicesV1() throws InterruptedException {
    //     if (session == null) {
    //         log.warn("IoTDB session is not initialized. Data insertion skipped.");
    //         return;
    //     }

    //     int numThreads = 1; // Single thread for debugging
    //     ExecutorService executor = Executors.newFixedThreadPool(numThreads);
    //     long baseTime = System.currentTimeMillis(); // Current time: ~1695766380000 (07:53 AM IST)
    //     long startTime = System.currentTimeMillis();

    //     for (int i = 0; i < 1; i++) { // Inserting only 1 device for now
    //         final int deviceId = i + 1;
    //         final int index = i;
    //         executor.submit(() -> {
    //             try {
    //                 String devicePath = "root.db.Kavach.TrainRRI.Train_" + deviceId;
    //                 long timestamp = baseTime + (index % 500);

    //                 // Dynamic INSERT statement (IoTDB 1.2.2 compatible)
    //                 String insertSql = String.format(
    //                     "INSERT INTO %s(time, abs_loc_correction, abs_loc_reset, adj_line_cnt, adj_loc_dir) " +
    //                     "VALUES (%d, %d, '%s', %d, '%s')",
    //                     devicePath, timestamp, deviceId % 100, (deviceId % 2 == 0) ? "Y" : "N", deviceId % 10, "Dir" + (deviceId % 2)
    //                 );

    //                 session.executeNonQueryStatement(insertSql);
    //                 session.executeNonQueryStatement("FLUSH");
    //                 log.info("Inserted data for device {} at timestamp {}", devicePath, timestamp);
    //             } catch (IoTDBConnectionException | StatementExecutionException e) {
    //                 log.error("Error inserting data for device {}: {}", deviceId, e.getMessage(), e);
    //             } catch (Exception e) {
    //                 log.error("Unexpected error for device {}: {}", deviceId, e.getMessage(), e);
    //             }
    //         });
    //     }

    //     executor.shutdown();
    //     executor.awaitTermination(2, TimeUnit.SECONDS);

    //     long endTimeExec = System.currentTimeMillis();
    //     long duration = endTimeExec - startTime;
    //     log.info("Inserted 1 message from 1 device in {} ms.", duration);
    //     if (duration >= 1000) {
    //         log.warn("Insertion took {} ms, exceeding 1 second target.", duration);
    //     }

    //     // Query to verify insertion
    //     queryInsertedData(baseTime);
    // }

    // public void queryInsertedData(long baseTime) {
    //     if (session == null) {
    //         log.warn("IoTDB session is not available for querying.");
    //         return;
    //     }

    //     try {
    //         String sql = "SELECT * FROM root.db.Kavach.TrainRRI.Train_* WHERE time >= " + baseTime + " AND time < " + (baseTime + 500);
    //         SessionDataSet dataSet = session.executeQueryStatement(sql);
    //         int count = 0;

    //         while (dataSet.hasNext()) {
    //             count++;
    //             log.info("Retrieved row {}: {}", count, dataSet.next());
    //         }

    //         log.info("Total rows retrieved: {}", count);
    //         dataSet.close();
    //     } catch (IoTDBConnectionException | StatementExecutionException e) {
    //         log.error("Error querying data: {}", e.getMessage(), e);
    //     }
    // }

    // // New method for dynamic INSERT to test connectivity
    // public void testConnectivityWithInsert() {
    //     if (session == null) {
    //         log.warn("IoTDB session is not available for testing connectivity.");
    //         return;
    //     }

    //     try {
    //         long currentTime = System.currentTimeMillis(); // Dynamic timestamp: 07:40 AM IST
    //         String devicePath = "root.db.Kavach.TrainRRI.TestConnectivity";
    //         String insertSql = String.format(
    //             "INSERT INTO %s(time, abs_loc_correction, abs_loc_reset, adj_line_cnt, adj_loc_dir) " +
    //             "VALUES (%d, 42, 'Y', 7, 'Dir1')",
    //             devicePath, currentTime
    //         );

    //         session.executeNonQueryStatement(insertSql);
    //         session.executeNonQueryStatement("FLUSH");

    //         log.info("Dynamic INSERT executed at timestamp {} for device {}.", currentTime, devicePath);

    //         // Verify the insertion
    //         String querySql = "SELECT abs_loc_correction, abs_loc_reset, adj_line_cnt, adj_loc_dir FROM " + devicePath + " WHERE time = " + currentTime;
    //         SessionDataSet dataSet = session.executeQueryStatement(querySql);
    //         int count = 0;

    //         while (dataSet.hasNext()) {
    //             count++;
    //             log.info("Verified row {}: {}", count, dataSet.next());
    //         }

    //         log.info("Total rows verified: {}", count);
    //         dataSet.close();
    //     } catch (IoTDBConnectionException | StatementExecutionException e) {
    //         log.error("Error testing connectivity with INSERT: {}", e.getMessage(), e);
    //     }
    // }

    // // private static final Logger log = LoggerFactory.getLogger(IoTDBDataInserter.class);
    // // private final Session session;
    // private final int totalRecords = 6000; // Total records for one device
    // private final int batchSize = 1000; // Records per batch
    // private final int numThreads = Runtime.getRuntime().availableProcessors(); // Use available CPU cores

    // private final int totalRecordsV1 = 6000; // Total records to insert
    // private final int numThreadsV1 = 6000; // One thread per record

    // // public IoTDBDataInserter(Session session) {
    // //     this.session = session;
    // // }

    // public void insertDataForDevicesV2() throws InterruptedException {
    //     if (session == null) {
    //         log.warn("IoTDB session is not initialized. Data insertion skipped.");
    //         return;
    //     }

    //     ExecutorService executor = Executors.newFixedThreadPool(numThreads);
    //     long baseTime = System.currentTimeMillis();
    //     long startTime = System.currentTimeMillis();
    //     String devicePath = "root.db.Kavach.TrainRRI.Train_1"; // Single device

    //     // Divide 6000 records among threads
    //     int recordsPerThread = totalRecords / numThreads;
    //     for (int i = 0; i < numThreads; i++) {
    //         final int threadIndex = i;
    //         executor.submit(() -> {
    //             try {
    //                 // Define measurements for the tablet
    //                 List<MeasurementSchema> schemaList = new ArrayList<>();
    //                 schemaList.add(new MeasurementSchema("abs_loc_correction", TSDataType.INT32));
    //                 schemaList.add(new MeasurementSchema("abs_loc_reset", TSDataType.TEXT));
    //                 schemaList.add(new MeasurementSchema("adj_line_cnt", TSDataType.INT32));
    //                 schemaList.add(new MeasurementSchema("adj_loc_dir", TSDataType.TEXT));

    //                 // Each thread handles a subset of records
    //                 int startRecord = threadIndex * recordsPerThread;
    //                 int endRecord = (threadIndex == numThreads - 1) ? totalRecords : startRecord + recordsPerThread;

    //                 for (int start = startRecord; start < endRecord; start += batchSize) {
    //                     int currentBatchSize = Math.min(batchSize, endRecord - start);
    //                     Tablet tablet = new Tablet(devicePath, schemaList, currentBatchSize);

    //                     for (int j = 0; j < currentBatchSize; j++) {
    //                         int recordIndex = start + j;
    //                         int rowIndex = tablet.rowSize++;
    //                         tablet.addTimestamp(rowIndex, baseTime + recordIndex);
    //                         tablet.addValue("abs_loc_correction", rowIndex, recordIndex % 100);
    //                         tablet.addValue("abs_loc_reset", rowIndex, (recordIndex % 2 == 0) ? "Y" : "N");
    //                         tablet.addValue("adj_line_cnt", rowIndex, recordIndex % 10);
    //                         tablet.addValue("adj_loc_dir", rowIndex, "Dir" + (recordIndex % 2));
    //                     }

    //                     // Insert the tablet
    //                     session.insertTablet(tablet);
    //                     log.info("Thread {} inserted batch of {} records for device {}", 
    //                              threadIndex, tablet.rowSize, devicePath);
    //                 }
    //             } catch (IoTDBConnectionException | StatementExecutionException e) {
    //                 log.error("Error inserting data in thread {}: {}", threadIndex, e.getMessage(), e);
    //             } catch (Exception e) {
    //                 log.error("Unexpected error in thread {}: {}", threadIndex, e.getMessage(), e);
    //             }
    //         });
    //     }

    //     // Shutdown executor and wait for completion
    //     executor.shutdown();
    //     boolean completed = executor.awaitTermination(60, TimeUnit.SECONDS);
    //     if (completed) {
    //         log.info("Inserted {} records for device {} in {} ms", 
    //                  totalRecords, devicePath, System.currentTimeMillis() - startTime);
    //     } else {
    //         log.warn("Data insertion did not complete within timeout");
    //     }
    // }

    // public void insertDataWithThreadsV3() throws InterruptedException {
    //     if (session == null) {
    //         log.warn("IoTDB session is not initialized. Data insertion skipped.");
    //         return;
    //     }

    //     ExecutorService executor = Executors.newFixedThreadPool(numThreadsV1);
    //     long baseTime = System.currentTimeMillis();
    //     long startTime = System.currentTimeMillis();
    //     String devicePath = "root.db.Kavach.TrainRRI.Train_1"; // Single device

    //     // Define measurement schema
    //     List<MeasurementSchema> schemaList = new ArrayList<>();
    //     schemaList.add(new MeasurementSchema("abs_loc_correction", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("abs_loc_reset", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("adj_line_cnt", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("adj_loc_dir", TSDataType.TEXT));

    //     // Submit one thread per record
    //     for (int i = 0; i < totalRecordsV1; i++) {
    //         final int recordIndex = i;
    //         executor.submit(() -> {
    //             try {
    //                 // Create a tablet for one record
    //                 Tablet tablet = new Tablet(devicePath, schemaList, 1);
    //                 tablet.addTimestamp(0, baseTime + recordIndex);
    //                 tablet.addValue("abs_loc_correction", 0, recordIndex % 100);
    //                 tablet.addValue("abs_loc_reset", 0, (recordIndex % 2 == 0) ? "Y" : "N");
    //                 tablet.addValue("adj_line_cnt", 0, recordIndex % 10);
    //                 tablet.addValue("adj_loc_dir", 0, "Dir" + (recordIndex % 2));
    //                 tablet.rowSize = 1;

    //                 // Insert the tablet
    //                 // synchronized (session) { // Synchronize to avoid session contention
    //                     // System.out.println("Inserting record " + recordIndex + " in thread " + Thread.currentThread().getId());
    //                     session.insertTablet(tablet);
    //                 // }
    //                 log.debug("Thread {} inserted record {} for device {}", 
    //                           Thread.currentThread().getId(), recordIndex, devicePath);
    //             } catch (IoTDBConnectionException | StatementExecutionException e) {
    //                 log.error("Error inserting record {} in thread {}: {}", 
    //                           recordIndex, Thread.currentThread().getId(), e.getMessage(), e);
    //             } catch (Exception e) {
    //                 log.error("Unexpected error for record {} in thread {}: {}", 
    //                           recordIndex, Thread.currentThread().getId(), e.getMessage(), e);
    //             }
    //         });
    //     }

    //     // Shutdown executor and wait for completion
    //     executor.shutdown();
    //     boolean completed = executor.awaitTermination(60, TimeUnit.SECONDS);
    //     if (completed) {
    //         long duration = System.currentTimeMillis() - startTime;
    //         log.info("Inserted {} records for device {} in {} ms", 
    //                  totalRecords, devicePath, duration);
    //     } else {
    //         log.warn("Data insertion did not complete within 60 seconds");
    //     }
    // }

    // public void insertDataWithThreadsV4() throws InterruptedException {
    //     if (session == null) {
    //         log.warn("IoTDB session is not initialized. Data insertion skipped.");
    //         return;
    //     }

    //     ExecutorService executor = Executors.newFixedThreadPool(numThreadsV1);
    //     long baseTime = System.currentTimeMillis();
    //     long startTime = System.currentTimeMillis();
    //     String devicePath = "root.db.Kavach.TrainRRI.Train_1"; // Single device

    //     // Define measurement schema with all 80 columns
    //     List<MeasurementSchema> schemaList = new ArrayList<>();
    //     schemaList.add(new MeasurementSchema("abs_loc_correction", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("abs_loc_reset", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("adj_line_cnt", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("adj_loc_dir", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("appr_stn_ilc_ibs_id", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("approaching_signal_distance", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("authority_type", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("authorized_speed", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("border_rfid_tag", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("classified_speed_info", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("crc", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("created_at", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("current_sig_aspect", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("message_date", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("dist_dup_tag", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("dst_loco_sos", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("frame_number", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("frame_offset", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("gp_count_info", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("gradient_info", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("lc_info", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("line_name", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("line_number", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("lm_count_info", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("ma_wrt_sig", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("mac_code", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("message_length", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("message_sequence", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("new_ma", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("next_sig_aspect", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("next_stn_comm", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("nms_system_id", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("onboard_kavach_identity", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("packet_message_length", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("packet_message_sequence", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("packet_name", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("receiver_identifier", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("ref_frame_num_tlm", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("ref_offset_int_tlm", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("ref_profile_id", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("req_shorten_ma", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("rfid_info_list", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("route_rfid_cnt", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("self_tin_list", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("sender_identifier", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("signal_ov", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("specific_protocol", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("speed_info", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("ssp_count_info", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("start_dist_to_loc_reset", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("stationary_kavach_id", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("stop_signal", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("sub_packet_length_tsrp", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("sub_packet_tsrp", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("sub_pkt_len_gp", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("sub_pkt_len_lc", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("sub_pkt_len_ma", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("sub_pkt_len_ssp", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("sub_pkt_len_tcp", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("sub_pkt_len_tsp", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("sub_pkt_len_tag", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("sub_pkt_type", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("sub_pkt_type_gp", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("sub_pkt_type_lc", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("sub_pkt_type_ssp", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("sub_pkt_type_tcp", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("sub_pkt_type_tsp", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("sub_pkt_type_tag", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("system_version", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("message_time", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("to_count_info", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("track_cond_cnt", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("track_cond_info", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("train_length_info_sts", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("train_section_type", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("trn_len_info_type", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("tsr_count", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("tsr_info", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("tsr_status", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("type_of_signal", TSDataType.TEXT));

    //     // Submit one thread per record
    //     for (int i = 0; i < totalRecordsV1; i++) {
    //         final int recordIndex = i;
    //         executor.submit(() -> {
    //             try {
    //                 // Create a tablet for one record
    //                 Tablet tablet = new Tablet(devicePath, schemaList, 1);
    //                 tablet.addTimestamp(0, baseTime + recordIndex);
    //                 tablet.addValue("abs_loc_correction", 0, recordIndex % 100);
    //                 tablet.addValue("abs_loc_reset", 0, (recordIndex % 2 == 0) ? "Y" : "N");
    //                 tablet.addValue("adj_line_cnt", 0, recordIndex % 10);
    //                 tablet.addValue("adj_loc_dir", 0, "Dir" + (recordIndex % 2));
    //                 tablet.addValue("appr_stn_ilc_ibs_id", 0, recordIndex % 1000);
    //                 tablet.addValue("approaching_signal_distance", 0, 100 + (recordIndex % 500));
    //                 tablet.addValue("authority_type", 0, "Type" + (recordIndex % 3));
    //                 tablet.addValue("authorized_speed", 0, 50 + (recordIndex % 150));
    //                 tablet.addValue("border_rfid_tag", 0, recordIndex % 10000);
    //                 tablet.addValue("classified_speed_info", 0, "SpeedClass" + (recordIndex % 5));
    //                 tablet.addValue("crc", 0, "CRC" + recordIndex);
    //                 tablet.addValue("created_at", 0, "2025-09-27T08:55:" + String.format("%02d", recordIndex % 60));
    //                 tablet.addValue("current_sig_aspect", 0, "Aspect" + (recordIndex % 4));
    //                 tablet.addValue("message_date", 0, "2025-09-27");
    //                 tablet.addValue("dist_dup_tag", 0, recordIndex % 200);
    //                 tablet.addValue("dst_loco_sos", 0, (recordIndex % 2 == 0) ? "SOS_ON" : "SOS_OFF");
    //                 tablet.addValue("frame_number", 0, recordIndex);
    //                 tablet.addValue("frame_offset", 0, "Offset" + (recordIndex % 10));
    //                 tablet.addValue("gp_count_info", 0, recordIndex % 50);
    //                 tablet.addValue("gradient_info", 0, "Gradient" + (recordIndex % 6));
    //                 tablet.addValue("lc_info", 0, "LC" + (recordIndex % 8));
    //                 tablet.addValue("line_name", 0, "Line" + (recordIndex % 10));
    //                 tablet.addValue("line_number", 0, "L" + (recordIndex % 100));
    //                 tablet.addValue("lm_count_info", 0, recordIndex % 20);
    //                 tablet.addValue("ma_wrt_sig", 0, 200 + (recordIndex % 300));
    //                 tablet.addValue("mac_code", 0, "MAC" + recordIndex);
    //                 tablet.addValue("message_length", 0, 100 + (recordIndex % 50));
    //                 tablet.addValue("message_sequence", 0, recordIndex);
    //                 tablet.addValue("new_ma", 0, 300 + (recordIndex % 200));
    //                 tablet.addValue("next_sig_aspect", 0, "NextAspect" + (recordIndex % 4));
    //                 tablet.addValue("next_stn_comm", 0, "Comm" + (recordIndex % 5));
    //                 tablet.addValue("nms_system_id", 0, recordIndex % 1000);
    //                 tablet.addValue("onboard_kavach_identity", 0, 1000 + (recordIndex % 1000));
    //                 tablet.addValue("packet_message_length", 0, 50 + (recordIndex % 50));
    //                 tablet.addValue("packet_message_sequence", 0, recordIndex % 100);
    //                 tablet.addValue("packet_name", 0, "Packet" + recordIndex);
    //                 tablet.addValue("receiver_identifier", 0, 2000 + (recordIndex % 1000));
    //                 tablet.addValue("ref_frame_num_tlm", 0, recordIndex % 500);
    //                 tablet.addValue("ref_offset_int_tlm", 0, recordIndex % 100);
    //                 tablet.addValue("ref_profile_id", 0, recordIndex % 200);
    //                 tablet.addValue("req_shorten_ma", 0, (recordIndex % 2 == 0) ? "YES" : "NO");
    //                 tablet.addValue("rfid_info_list", 0, "RFIDList" + recordIndex);
    //                 tablet.addValue("route_rfid_cnt", 0, recordIndex % 30);
    //                 tablet.addValue("self_tin_list", 0, "TIN" + recordIndex);
    //                 tablet.addValue("sender_identifier", 0, 3000 + (recordIndex % 1000));
    //                 tablet.addValue("signal_ov", 0, recordIndex % 100);
    //                 tablet.addValue("specific_protocol", 0, "Protocol" + (recordIndex % 3));
    //                 tablet.addValue("speed_info", 0, "Speed" + (recordIndex % 10));
    //                 tablet.addValue("ssp_count_info", 0, recordIndex % 40);
    //                 tablet.addValue("start_dist_to_loc_reset", 0, 50 + (recordIndex % 200));
    //                 tablet.addValue("stationary_kavach_id", 0, 4000 + (recordIndex % 1000));
    //                 tablet.addValue("stop_signal", 0, (recordIndex % 2 == 0) ? "STOP" : "GO");
    //                 tablet.addValue("sub_packet_length_tsrp", 0, 20 + (recordIndex % 30));
    //                 tablet.addValue("sub_packet_tsrp", 0, "TSRP" + recordIndex);
    //                 tablet.addValue("sub_pkt_len_gp", 0, 10 + (recordIndex % 20));
    //                 tablet.addValue("sub_pkt_len_lc", 0, 15 + (recordIndex % 25));
    //                 tablet.addValue("sub_pkt_len_ma", 0, 25 + (recordIndex % 25));
    //                 tablet.addValue("sub_pkt_len_ssp", 0, 30 + (recordIndex % 20));
    //                 tablet.addValue("sub_pkt_len_tcp", 0, 35 + (recordIndex % 25));
    //                 tablet.addValue("sub_pkt_len_tsp", 0, 40 + (recordIndex % 20));
    //                 tablet.addValue("sub_pkt_len_tag", 0, 45 + (recordIndex % 25));
    //                 tablet.addValue("sub_pkt_type", 0, "Type" + (recordIndex % 5));
    //                 tablet.addValue("sub_pkt_type_gp", 0, "GPType" + (recordIndex % 5));
    //                 tablet.addValue("sub_pkt_type_lc", 0, "LCType" + (recordIndex % 5));
    //                 tablet.addValue("sub_pkt_type_ssp", 0, "SSPType" + (recordIndex % 5));
    //                 tablet.addValue("sub_pkt_type_tcp", 0, "TCPType" + (recordIndex % 5));
    //                 tablet.addValue("sub_pkt_type_tsp", 0, "TSPType" + (recordIndex % 5));
    //                 tablet.addValue("sub_pkt_type_tag", 0, "TagType" + (recordIndex % 5));
    //                 tablet.addValue("system_version", 0, 1 + (recordIndex % 10));
    //                 tablet.addValue("message_time", 0, "08:55:" + String.format("%02d", recordIndex % 60));
    //                 tablet.addValue("to_count_info", 0, recordIndex % 15);
    //                 tablet.addValue("track_cond_cnt", 0, recordIndex % 25);
    //                 tablet.addValue("track_cond_info", 0, "TrackCond" + recordIndex);
    //                 tablet.addValue("train_length_info_sts", 0, "LengthSTS" + (recordIndex % 3));
    //                 tablet.addValue("train_section_type", 0, "Section" + (recordIndex % 4));
    //                 tablet.addValue("trn_len_info_type", 0, "LenType" + (recordIndex % 3));
    //                 tablet.addValue("tsr_count", 0, recordIndex % 20);
    //                 tablet.addValue("tsr_info", 0, "TSR" + recordIndex);
    //                 tablet.addValue("tsr_status", 0, (recordIndex % 2 == 0) ? "ACTIVE" : "INACTIVE");
    //                 tablet.addValue("type_of_signal", 0, "SignalType" + (recordIndex % 3));
    //                 tablet.rowSize = 1;

    //                 // Insert the tablet
    //                 // synchronized (session) { // Synchronize to avoid session contention
    //                     session.insertTablet(tablet);
    //                 // }
    //                 log.debug("Thread {} inserted record {} for device {}", 
    //                           Thread.currentThread().getId(), recordIndex, devicePath);
    //             } catch (IoTDBConnectionException | StatementExecutionException e) {
    //                 log.error("Error inserting record {} in thread {}: {}", 
    //                           recordIndex, Thread.currentThread().getId(), e.getMessage(), e);
    //             } catch (Exception e) {
    //                 log.error("Unexpected error for record {} in thread {}: {}", 
    //                           recordIndex, Thread.currentThread().getId(), e.getMessage(), e);
    //             }
    //         });
    //     }

    //     // Shutdown executor and wait for completion
    //     executor.shutdown();
    //     boolean completed = executor.awaitTermination(60, TimeUnit.SECONDS);
    //     if (completed) {
    //         long duration = System.currentTimeMillis() - startTime;
    //         log.info("Inserted {} records for device {} in {} ms", 
    //                  totalRecords, devicePath, duration);
    //     } else {
    //         log.warn("Data insertion did not complete within 60 seconds");
    //     }
    // }

    // // private long totalRecordsV5 = 10_000_000; // 4 crore records
    // private long totalRecordsV5 = 10_000_000; 
    // private int batchSizeV5 = 10_000; // Records per batch (reduced for better stability)
    // private int numThreadsV5 = Runtime.getRuntime().availableProcessors(); // Default to CPU cores
    // private int timeoutMinutes = 60; // Timeout for executor shutdown (increased for large datasets)
    // private final AtomicLong recordsInserted = new AtomicLong(0); // Track total records

    // // Setters for configurability
    // public void setTotalRecordsV5(long totalRecordsV5) {
    //     this.totalRecordsV5 = totalRecordsV5;
    // }

    // public void setBatchSizeV5(int batchSizeV5) {
    //     this.batchSizeV5 = batchSizeV5;
    // }

    // public void setNumThreadsV5(int numThreadsV5) {
    //     this.numThreadsV5 = numThreadsV5;
    // }

    // public void setTimeoutMinutes(int timeoutMinutes) {
    //     this.timeoutMinutes = timeoutMinutes;
    // }

    // public void insertBulkDataV5() throws InterruptedException {
    //     if (session == null) {
    //         log.warn("IoTDB session is not initialized. Data insertion skipped.");
    //         return;
    //     }

    //     long startTime = System.currentTimeMillis();
    //     // Reduce thread pool size to avoid session contention
    //     int actualThreads = Math.min(numThreadsV5, 4); // Limit to 4 threads max
    //     ExecutorService executor = Executors.newFixedThreadPool(actualThreads);
    //     String devicePath = "root.db.Kavach.TrainRRI.Train_1"; // Single device
    //     long baseTime = System.currentTimeMillis();
        
    //     log.info("Starting bulk insert: {} records, {} threads, {} batch size", 
    //              totalRecordsV5, actualThreads, batchSizeV5);

    //     // Define measurement schema with all 80 columns
    //     List<MeasurementSchema> schemaList = new ArrayList<>();
    //     schemaList.add(new MeasurementSchema("abs_loc_correction", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("abs_loc_reset", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("adj_line_cnt", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("adj_loc_dir", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("appr_stn_ilc_ibs_id", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("approaching_signal_distance", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("authority_type", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("authorized_speed", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("border_rfid_tag", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("classified_speed_info", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("crc", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("created_at", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("current_sig_aspect", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("message_date", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("dist_dup_tag", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("dst_loco_sos", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("frame_number", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("frame_offset", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("gp_count_info", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("gradient_info", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("lc_info", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("line_name", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("line_number", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("lm_count_info", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("ma_wrt_sig", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("mac_code", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("message_length", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("message_sequence", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("new_ma", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("next_sig_aspect", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("next_stn_comm", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("nms_system_id", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("onboard_kavach_identity", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("packet_message_length", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("packet_message_sequence", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("packet_name", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("receiver_identifier", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("ref_frame_num_tlm", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("ref_offset_int_tlm", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("ref_profile_id", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("req_shorten_ma", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("rfid_info_list", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("route_rfid_cnt", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("self_tin_list", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("sender_identifier", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("signal_ov", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("specific_protocol", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("speed_info", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("ssp_count_info", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("start_dist_to_loc_reset", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("stationary_kavach_id", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("stop_signal", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("sub_packet_length_tsrp", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("sub_packet_tsrp", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("sub_pkt_len_gp", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("sub_pkt_len_lc", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("sub_pkt_len_ma", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("sub_pkt_len_ssp", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("sub_pkt_len_tcp", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("sub_pkt_len_tsp", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("sub_pkt_len_tag", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("sub_pkt_type", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("sub_pkt_type_gp", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("sub_pkt_type_lc", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("sub_pkt_type_ssp", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("sub_pkt_type_tcp", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("sub_pkt_type_tsp", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("sub_pkt_type_tag", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("system_version", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("message_time", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("to_count_info", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("track_cond_cnt", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("track_cond_info", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("train_length_info_sts", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("train_section_type", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("trn_len_info_type", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("tsr_count", TSDataType.INT32));
    //     schemaList.add(new MeasurementSchema("tsr_info", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("tsr_status", TSDataType.TEXT));
    //     schemaList.add(new MeasurementSchema("type_of_signal", TSDataType.TEXT));

    //     // Divide records among threads
    //     long recordsPerThread = totalRecordsV5 / actualThreads;
    //     for (int i = 0; i < actualThreads; i++) {
    //         final int threadIndex = i;
    //         executor.submit(() -> {
    //             long startRecord = threadIndex * recordsPerThread;
    //             long endRecord = (threadIndex == actualThreads - 1) ? totalRecordsV5 : startRecord + recordsPerThread;
    //             try {
    //                 long threadStartTime = System.currentTimeMillis();

    //                 for (long start = startRecord; start < endRecord; start += batchSizeV5) {
    //                     long currentBatchSize = Math.min(batchSizeV5, endRecord - start);
    //                     Tablet tablet = new Tablet(devicePath, schemaList, (int) currentBatchSize);

    //                     for (int j = 0; j < currentBatchSize; j++) {
    //                         long recordIndex = start + j;
    //                         int rowIndex = tablet.rowSize++;
    //                         tablet.addTimestamp(rowIndex, baseTime + recordIndex);
    //                         tablet.addValue("abs_loc_correction", rowIndex, (int) (recordIndex % 100));
    //                         tablet.addValue("abs_loc_reset", rowIndex, (recordIndex % 2 == 0) ? "Y" : "N");
    //                         tablet.addValue("adj_line_cnt", rowIndex, (int) (recordIndex % 10));
    //                         tablet.addValue("adj_loc_dir", rowIndex, "Dir" + (recordIndex % 2));
    //                         tablet.addValue("appr_stn_ilc_ibs_id", rowIndex, (int) (recordIndex % 1000));
    //                         tablet.addValue("approaching_signal_distance", rowIndex, 100 + (int) (recordIndex % 500));
    //                         tablet.addValue("authority_type", rowIndex, "Type" + (recordIndex % 3));
    //                         tablet.addValue("authorized_speed", rowIndex, 50 + (int) (recordIndex % 150));
    //                         tablet.addValue("border_rfid_tag", rowIndex, (int) (recordIndex % 10000));
    //                         tablet.addValue("classified_speed_info", rowIndex, "SpeedClass" + (recordIndex % 5));
    //                         tablet.addValue("crc", rowIndex, "CRC" + recordIndex);
    //                         tablet.addValue("created_at", rowIndex, "2025-09-27T09:13:" + String.format("%02d", recordIndex % 60));
    //                         tablet.addValue("current_sig_aspect", rowIndex, "Aspect" + (recordIndex % 4));
    //                         tablet.addValue("message_date", rowIndex, "2025-09-27");
    //                         tablet.addValue("dist_dup_tag", rowIndex, (int) (recordIndex % 200));
    //                         tablet.addValue("dst_loco_sos", rowIndex, (recordIndex % 2 == 0) ? "SOS_ON" : "SOS_OFF");
    //                         tablet.addValue("frame_number", rowIndex, (int) recordIndex);
    //                         tablet.addValue("frame_offset", rowIndex, "Offset" + (recordIndex % 10));
    //                         tablet.addValue("gp_count_info", rowIndex, (int) (recordIndex % 50));
    //                         tablet.addValue("gradient_info", rowIndex, "Gradient" + (recordIndex % 6));
    //                         tablet.addValue("lc_info", rowIndex, "LC" + (recordIndex % 8));
    //                         tablet.addValue("line_name", rowIndex, "Line" + (recordIndex % 10));
    //                         tablet.addValue("line_number", rowIndex, "L" + (recordIndex % 100));
    //                         tablet.addValue("lm_count_info", rowIndex, (int) (recordIndex % 20));
    //                         tablet.addValue("ma_wrt_sig", rowIndex, 200 + (int) (recordIndex % 300));
    //                         tablet.addValue("mac_code", rowIndex, "MAC" + recordIndex);
    //                         tablet.addValue("message_length", rowIndex, 100 + (int) (recordIndex % 50));
    //                         tablet.addValue("message_sequence", rowIndex, (int) recordIndex);
    //                         tablet.addValue("new_ma", rowIndex, 300 + (int) (recordIndex % 200));
    //                         tablet.addValue("next_sig_aspect", rowIndex, "NextAspect" + (recordIndex % 4));
    //                         tablet.addValue("next_stn_comm", rowIndex, "Comm" + (recordIndex % 5));
    //                         tablet.addValue("nms_system_id", rowIndex, (int) (recordIndex % 1000));
    //                         tablet.addValue("onboard_kavach_identity", rowIndex, 1000 + (int) (recordIndex % 1000));
    //                         tablet.addValue("packet_message_length", rowIndex, 50 + (int) (recordIndex % 50));
    //                         tablet.addValue("packet_message_sequence", rowIndex, (int) (recordIndex % 100));
    //                         tablet.addValue("packet_name", rowIndex, "Packet" + recordIndex);
    //                         tablet.addValue("receiver_identifier", rowIndex, 2000 + (int) (recordIndex % 1000));
    //                         tablet.addValue("ref_frame_num_tlm", rowIndex, (int) (recordIndex % 500));
    //                         tablet.addValue("ref_offset_int_tlm", rowIndex, (int) (recordIndex % 100));
    //                         tablet.addValue("ref_profile_id", rowIndex, (int) (recordIndex % 200));
    //                         tablet.addValue("req_shorten_ma", rowIndex, (recordIndex % 2 == 0) ? "YES" : "NO");
    //                         tablet.addValue("rfid_info_list", rowIndex, "RFIDList" + recordIndex);
    //                         tablet.addValue("route_rfid_cnt", rowIndex, (int) (recordIndex % 30));
    //                         tablet.addValue("self_tin_list", rowIndex, "TIN" + recordIndex);
    //                         tablet.addValue("sender_identifier", rowIndex, 3000 + (int) (recordIndex % 1000));
    //                         tablet.addValue("signal_ov", rowIndex, (int) (recordIndex % 100));
    //                         tablet.addValue("specific_protocol", rowIndex, "Protocol" + (recordIndex % 3));
    //                         tablet.addValue("speed_info", rowIndex, "Speed" + (recordIndex % 10));
    //                         tablet.addValue("ssp_count_info", rowIndex, (int) (recordIndex % 40));
    //                         tablet.addValue("start_dist_to_loc_reset", rowIndex, 50 + (int) (recordIndex % 200));
    //                         tablet.addValue("stationary_kavach_id", rowIndex, 4000 + (int) (recordIndex % 1000));
    //                         tablet.addValue("stop_signal", rowIndex, (recordIndex % 2 == 0) ? "STOP" : "GO");
    //                         tablet.addValue("sub_packet_length_tsrp", rowIndex, 20 + (int) (recordIndex % 30));
    //                         tablet.addValue("sub_packet_tsrp", rowIndex, "TSRP" + recordIndex);
    //                         tablet.addValue("sub_pkt_len_gp", rowIndex, 10 + (int) (recordIndex % 20));
    //                         tablet.addValue("sub_pkt_len_lc", rowIndex, 15 + (int) (recordIndex % 25));
    //                         tablet.addValue("sub_pkt_len_ma", rowIndex, 25 + (int) (recordIndex % 25));
    //                         tablet.addValue("sub_pkt_len_ssp", rowIndex, 30 + (int) (recordIndex % 20));
    //                         tablet.addValue("sub_pkt_len_tcp", rowIndex, 35 + (int) (recordIndex % 25));
    //                         tablet.addValue("sub_pkt_len_tsp", rowIndex, 40 + (int) (recordIndex % 20));
    //                         tablet.addValue("sub_pkt_len_tag", rowIndex, 45 + (int) (recordIndex % 25));
    //                         tablet.addValue("sub_pkt_type", rowIndex, "Type" + (recordIndex % 5));
    //                         tablet.addValue("sub_pkt_type_gp", rowIndex, "GPType" + (recordIndex % 5));
    //                         tablet.addValue("sub_pkt_type_lc", rowIndex, "LCType" + (recordIndex % 5));
    //                         tablet.addValue("sub_pkt_type_ssp", rowIndex, "SSPType" + (recordIndex % 5));
    //                         tablet.addValue("sub_pkt_type_tcp", rowIndex, "TCPType" + (recordIndex % 5));
    //                         tablet.addValue("sub_pkt_type_tsp", rowIndex, "TSPType" + (recordIndex % 5));
    //                         tablet.addValue("sub_pkt_type_tag", rowIndex, "TagType" + (recordIndex % 5));
    //                         tablet.addValue("system_version", rowIndex, 1 + (int) (recordIndex % 10));
    //                         tablet.addValue("message_time", rowIndex, "09:13:" + String.format("%02d", recordIndex % 60));
    //                         tablet.addValue("to_count_info", rowIndex, (int) (recordIndex % 15));
    //                         tablet.addValue("track_cond_cnt", rowIndex, (int) (recordIndex % 25));
    //                         tablet.addValue("track_cond_info", rowIndex, "TrackCond" + recordIndex);
    //                         tablet.addValue("train_length_info_sts", rowIndex, "LengthSTS" + (recordIndex % 3));
    //                         tablet.addValue("train_section_type", rowIndex, "Section" + (recordIndex % 4));
    //                         tablet.addValue("trn_len_info_type", rowIndex, "LenType" + (recordIndex % 3));
    //                         tablet.addValue("tsr_count", rowIndex, (int) (recordIndex % 20));
    //                         tablet.addValue("tsr_info", rowIndex, "TSR" + recordIndex);
    //                         tablet.addValue("tsr_status", rowIndex, (recordIndex % 2 == 0) ? "ACTIVE" : "INACTIVE");
    //                         tablet.addValue("type_of_signal", rowIndex, "SignalType" + (recordIndex % 3));
    //                     }

    //                     // Insert the tablet
    //                     synchronized (session) {
    //                         session.insertTablet(tablet);
    //                         session.executeNonQueryStatement("FLUSH"); // Force flush to disk
    //                     }
    //                     recordsInserted.addAndGet(currentBatchSize);
    //                     long batchDuration = System.currentTimeMillis() - threadStartTime;
    //                     log.info("Thread {} inserted batch of {} records (total: {}) in {} ms",
    //                              threadIndex, currentBatchSize, recordsInserted.get(), batchDuration);
    //                 }
    //             } catch (IoTDBConnectionException | StatementExecutionException e) {
    //                 log.error("Error in thread {} for records {}-{}: {}",
    //                           threadIndex, startRecord, endRecord, e.getMessage(), e);
    //             } catch (Exception e) {
    //                 log.error("Unexpected error in thread {} for records {}-{}: {}",
    //                           threadIndex, startRecord, endRecord, e.getMessage(), e);
    //             }
    //         });
    //     }

    //     // Shutdown executor and wait for completion
    //     executor.shutdown();
    //     boolean completed = executor.awaitTermination(timeoutMinutes, TimeUnit.MINUTES);
    //     long totalDuration = System.currentTimeMillis() - startTime;
    //     if (completed) {
    //         log.info("Inserted {} records for device {} in {} ms ({} seconds, throughput: {} records/sec)",
    //                  totalRecordsV5, devicePath, totalDuration, totalDuration / 1000.0,
    //                  totalRecordsV5 / (totalDuration / 1000.0));
    //     } else {
    //         log.warn("Data insertion did not complete within {} minutes. Inserted {} records.",
    //                  timeoutMinutes, recordsInserted.get());
    //     }
    // }

    // @PreDestroy
    // public void shutdown() {
    //     if (session != null) {
    //         try {
    //             session.close();
    //             log.info("IoTDB session closed successfully.");
    //         } catch (Exception e) {
    //             log.error("Error closing IoTDB session: {}", e.getMessage(), e);
    //         }
    //     }
    // }
    
    @Service
    @Slf4j
    public class IoTDBService {

        private Session session;
        private final List<MeasurementSchema> schemas = new ArrayList<>();
        private long totalRecordsV5 = 777_600_000; // 4.32M packets/day * 180 days
        private int batchSizeV5 = 10_000; // Records per batch
        private int numThreadsV5 = Runtime.getRuntime().availableProcessors(); // Default to CPU cores
        private int numStations = 100; // 100 stations
        private int timeoutMinutes = 120; // Timeout for executor shutdown
        private long packetIntervalMs = 2000L; // Configurable: time between packets per station (2 seconds)
        private final AtomicLong recordsInserted = new AtomicLong(0); // Track total records

        public IoTDBService() {
            initSchemas();
            try {
                session = new Session("localhost", 6667, "root", "root");
                session.open();
                log.info("Connected to IoTDB successfully.");
            } catch (IoTDBConnectionException e) {
                log.error("Failed to initialize IoTDB session: {}", e.getMessage(), e);
                session = null;
            }
        }

        private void initSchemas() {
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

        // Setters for configurability
        public void setTotalRecordsV5(long totalRecordsV5) {
            this.totalRecordsV5 = totalRecordsV5;
        }

        public void setBatchSizeV5(int batchSizeV5) {
            this.batchSizeV5 = batchSizeV5;
        }

        public void setNumThreadsV5(int numThreadsV5) {
            this.numThreadsV5 = numThreadsV5;
        }

        public void setNumStations(int numStations) {
            this.numStations = numStations;
        }

        public void setTimeoutMinutes(int timeoutMinutes) {
            this.timeoutMinutes = timeoutMinutes;
        }

        /**
         * Set the packet interval in milliseconds (time between packets per station)
         * Default is 2000ms (2 seconds)
         */
        public void setPacketIntervalMs(long packetIntervalMs) {
            if (packetIntervalMs <= 0) {
                throw new IllegalArgumentException("Packet interval must be positive");
            }
            this.packetIntervalMs = packetIntervalMs;
        }

        public void insertBulkDataV5(long baseTime) throws InterruptedException {
            if (session == null) {
                log.warn("IoTDB session is not initialized. Data insertion skipped.");
                return;
            }

            // Validate session connectivity
            try {
                session.executeQueryStatement("SHOW DATABASES");
            } catch (Exception e) {
                log.error("IoTDB session is not connected: {}", e.getMessage());
                return;
            }

            long startTime = System.currentTimeMillis();
            int actualThreads = Math.min(numThreadsV5, 4); // Limit to 4 threads for stability
            ExecutorService executor = Executors.newFixedThreadPool(actualThreads);

            long recordsPerStation = totalRecordsV5 / numStations; // 7,776,000 records/station

            // Calculate expected time span
            long expectedTimeSpanMs = recordsPerStation * packetIntervalMs; // Should be ~6 months
            long expectedDays = expectedTimeSpanMs / (24 * 60 * 60 * 1000L);

            log.info(
                    "Starting bulk insert: {} total records, {} stations, {} records/station, {} threads, {} batch size",
                    totalRecordsV5, numStations, recordsPerStation, actualThreads, batchSizeV5);
            log.info("Packet interval: {}ms, Expected time span: {} days, Base time: {}",
                    packetIntervalMs, expectedDays, new java.util.Date(baseTime));

            // Divide stations among threads
            int stationsPerThread = numStations / actualThreads;
            for (int t = 0; t < actualThreads; t++) {
                final int threadIndex = t;
                executor.submit(() -> {
                    long threadStartTime = System.currentTimeMillis();
                    int startStation = threadIndex * stationsPerThread;
                    int endStation = (threadIndex == actualThreads - 1) ? numStations
                            : startStation + stationsPerThread;

                    // Create separate session for each thread to avoid concurrency issues
                    Session threadSession;
                    try {
                        threadSession = new Session("localhost", 6667, "root", "root");
                        threadSession.open();
                    } catch (IoTDBConnectionException e) {
                        log.error("Failed to create thread session for thread {}: {}", threadIndex, e.getMessage());
                        return;
                    }

                    try {
                        for (int s = startStation; s < endStation; s++) {
                            String devicePath = "root.db.Kavach.TrainRRI.Station_" + (s + 1);

                            try {
                                for (long batchStart = 0; batchStart < recordsPerStation; batchStart += batchSizeV5) {
                                    long currentBatchSize = Math.min(batchSizeV5, recordsPerStation - batchStart);
                                    Tablet tablet = new Tablet(devicePath, schemas, (int) currentBatchSize);

                                    for (int j = 0; j < currentBatchSize; j++) {
                                        long packetSequence = batchStart + j; // Packet sequence for this station
                                        int rowIndex = tablet.rowSize++;

                                        // FIXED: Correct timestamp calculation
                                        // Each station sends packets every packetIntervalMs starting from baseTime
                                        long timestamp = baseTime + (packetSequence * packetIntervalMs);
                                        tablet.addTimestamp(rowIndex, timestamp);

                                        // Generate sample data (using packetSequence for variety)
                                        addSampleDataToTablet(tablet, rowIndex, packetSequence, timestamp);
                                    }

                                    // Insert the tablet
                                    threadSession.insertTablet(tablet);
                                    long totalInserted = recordsInserted.addAndGet(currentBatchSize);

                                    // Log progress every 100 batches to avoid log spam
                                    if ((batchStart / batchSizeV5) % 100 == 0) {
                                        log.info(
                                                "Thread {} - Station {}: inserted batch {} of {} (total progress: {}/{})",
                                                threadIndex, s + 1, (batchStart / batchSizeV5) + 1,
                                                (recordsPerStation + batchSizeV5 - 1) / batchSizeV5,
                                                totalInserted, totalRecordsV5);
                                    }
                                }

                                log.info("Thread {} completed Station {} - {} records inserted",
                                        threadIndex, s + 1, recordsPerStation);

                            } catch (Exception e) {
                                log.error("Error inserting data for {} in thread {}: {}",
                                        devicePath, threadIndex, e.getMessage(), e);
                            }
                        }
                    } finally {
                        try {
                            threadSession.close();
                        } catch (Exception e) {
                            log.warn("Error closing thread session for thread {}: {}", threadIndex, e.getMessage());
                        }
                    }

                    long threadDuration = System.currentTimeMillis() - threadStartTime;
                    log.info("Thread {} completed {} stations in {} ms",
                            threadIndex, endStation - startStation, threadDuration);
                });
            }

            // Shutdown executor and wait for completion
            executor.shutdown();
            boolean completed = executor.awaitTermination(timeoutMinutes, TimeUnit.MINUTES);
            long duration = System.currentTimeMillis() - startTime;

            if (completed) {
                log.info("Successfully inserted {} records across {} stations in {} ms",
                        recordsInserted.get(), numStations, duration);
            } else {
                log.warn("Data insertion did not complete within {} minutes. Inserted {} of {} records.",
                        timeoutMinutes, recordsInserted.get(), totalRecordsV5);
                executor.shutdownNow(); // Force shutdown
            }
        }

        private void addSampleDataToTablet(Tablet tablet, int rowIndex, long packetSequence, long timestamp) {
            // Extract your existing data generation logic into this method for better
            // maintainability
            tablet.addValue("abs_loc_correction", rowIndex, (int) (packetSequence % 100));
            tablet.addValue("abs_loc_reset", rowIndex, Binary.valueOf((packetSequence % 2 == 0) ? "Y" : "N"));
            tablet.addValue("adj_line_cnt", rowIndex, (int) (packetSequence % 10));
            tablet.addValue("adj_loc_dir", rowIndex, Binary.valueOf("Dir" + (packetSequence % 2)));
            tablet.addValue("appr_stn_ilc_ibs_id", rowIndex, (int) (packetSequence % 1000));
            tablet.addValue("approaching_signal_distance", rowIndex, 100 + (int) (packetSequence % 500));
            tablet.addValue("authority_type", rowIndex, Binary.valueOf("Type" + (packetSequence % 3)));
            tablet.addValue("authorized_speed", rowIndex, 50 + (int) (packetSequence % 150));
            tablet.addValue("border_rfid_tag", rowIndex, (int) (packetSequence % 10000));
            tablet.addValue("classified_speed_info", rowIndex, Binary.valueOf("SpeedClass" + (packetSequence % 5)));
            tablet.addValue("crc", rowIndex, Binary.valueOf("CRC" + packetSequence));
            tablet.addValue("created_at", rowIndex, Binary.valueOf(
                    new java.text.SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss").format(new java.util.Date(timestamp))));
            tablet.addValue("current_sig_aspect", rowIndex, Binary.valueOf("Aspect" + (packetSequence % 4)));
            tablet.addValue("message_date", rowIndex,
                    Binary.valueOf(new java.text.SimpleDateFormat("yyyy-MM-dd").format(new java.util.Date(timestamp))));
            tablet.addValue("dist_dup_tag", rowIndex, (int) (packetSequence % 200));
            tablet.addValue("dst_loco_sos", rowIndex, Binary.valueOf((packetSequence % 2 == 0) ? "SOS_ON" : "SOS_OFF"));
            tablet.addValue("frame_number", rowIndex, (int) packetSequence);
            tablet.addValue("frame_offset", rowIndex, Binary.valueOf("Offset" + (packetSequence % 10)));
            tablet.addValue("gp_count_info", rowIndex, (int) (packetSequence % 50));
            tablet.addValue("gradient_info", rowIndex, Binary.valueOf("Gradient" + (packetSequence % 6)));
            tablet.addValue("lc_info", rowIndex, Binary.valueOf("LC" + (packetSequence % 8)));
            tablet.addValue("line_name", rowIndex, Binary.valueOf("Line" + (packetSequence % 10)));
            tablet.addValue("line_number", rowIndex, Binary.valueOf("L" + (packetSequence % 100)));
            tablet.addValue("lm_count_info", rowIndex, (int) (packetSequence % 20));
            tablet.addValue("ma_wrt_sig", rowIndex, 200 + (int) (packetSequence % 300));
            tablet.addValue("mac_code", rowIndex, Binary.valueOf("MAC" + packetSequence));
            tablet.addValue("message_length", rowIndex, 100 + (int) (packetSequence % 50));
            tablet.addValue("message_sequence", rowIndex, (int) packetSequence);
            tablet.addValue("new_ma", rowIndex, 300 + (int) (packetSequence % 200));
            tablet.addValue("next_sig_aspect", rowIndex, Binary.valueOf("NextAspect" + (packetSequence % 4)));
            tablet.addValue("next_stn_comm", rowIndex, Binary.valueOf("Comm" + (packetSequence % 5)));
            tablet.addValue("nms_system_id", rowIndex, (int) (packetSequence % 1000));
            tablet.addValue("onboard_kavach_identity", rowIndex, 1000 + (int) (packetSequence % 1000));
            tablet.addValue("packet_message_length", rowIndex, 50 + (int) (packetSequence % 50));
            tablet.addValue("packet_message_sequence", rowIndex, (int) (packetSequence % 100));
            tablet.addValue("packet_name", rowIndex, Binary.valueOf("Packet" + packetSequence));
            tablet.addValue("receiver_identifier", rowIndex, 2000 + (int) (packetSequence % 1000));
            tablet.addValue("ref_frame_num_tlm", rowIndex, (int) (packetSequence % 500));
            tablet.addValue("ref_offset_int_tlm", rowIndex, (int) (packetSequence % 100));
            tablet.addValue("ref_profile_id", rowIndex, (int) (packetSequence % 200));
            tablet.addValue("req_shorten_ma", rowIndex, Binary.valueOf((packetSequence % 2 == 0) ? "YES" : "NO"));
            tablet.addValue("rfid_info_list", rowIndex, Binary.valueOf("RFIDList" + packetSequence));
            tablet.addValue("route_rfid_cnt", rowIndex, (int) (packetSequence % 30));
            tablet.addValue("self_tin_list", rowIndex, Binary.valueOf("TIN" + packetSequence));
            tablet.addValue("sender_identifier", rowIndex, 3000 + (int) (packetSequence % 1000));
            tablet.addValue("signal_ov", rowIndex, (int) (packetSequence % 100));
            tablet.addValue("specific_protocol", rowIndex, Binary.valueOf("Protocol" + (packetSequence % 3)));
            tablet.addValue("speed_info", rowIndex, Binary.valueOf("Speed" + (packetSequence % 10)));
            tablet.addValue("ssp_count_info", rowIndex, (int) (packetSequence % 40));
            tablet.addValue("start_dist_to_loc_reset", rowIndex, 50 + (int) (packetSequence % 200));
            tablet.addValue("stationary_kavach_id", rowIndex, 4000 + (int) (packetSequence % 1000));
            tablet.addValue("stop_signal", rowIndex, Binary.valueOf((packetSequence % 2 == 0) ? "STOP" : "GO"));
            tablet.addValue("sub_packet_length_tsrp", rowIndex, 20 + (int) (packetSequence % 30));
            tablet.addValue("sub_packet_tsrp", rowIndex, Binary.valueOf("TSRP" + packetSequence));
            tablet.addValue("sub_pkt_len_gp", rowIndex, 10 + (int) (packetSequence % 20));
            tablet.addValue("sub_pkt_len_lc", rowIndex, 15 + (int) (packetSequence % 25));
            tablet.addValue("sub_pkt_len_ma", rowIndex, 25 + (int) (packetSequence % 25));
            tablet.addValue("sub_pkt_len_ssp", rowIndex, 30 + (int) (packetSequence % 20));
            tablet.addValue("sub_pkt_len_tcp", rowIndex, 35 + (int) (packetSequence % 25));
            tablet.addValue("sub_pkt_len_tsp", rowIndex, 40 + (int) (packetSequence % 20));
            tablet.addValue("sub_pkt_len_tag", rowIndex, 45 + (int) (packetSequence % 25));
            tablet.addValue("sub_pkt_type", rowIndex, Binary.valueOf("Type" + (packetSequence % 5)));
            tablet.addValue("sub_pkt_type_gp", rowIndex, Binary.valueOf("GPType" + (packetSequence % 5)));
            tablet.addValue("sub_pkt_type_lc", rowIndex, Binary.valueOf("LCType" + (packetSequence % 5)));
            tablet.addValue("sub_pkt_type_ssp", rowIndex, Binary.valueOf("SSPType" + (packetSequence % 5)));
            tablet.addValue("sub_pkt_type_tcp", rowIndex, Binary.valueOf("TCPType" + (packetSequence % 5)));
            tablet.addValue("sub_pkt_type_tsp", rowIndex, Binary.valueOf("TSPType" + (packetSequence % 5)));
            tablet.addValue("sub_pkt_type_tag", rowIndex, Binary.valueOf("TagType" + (packetSequence % 5)));
            tablet.addValue("system_version", rowIndex, 1 + (int) (packetSequence % 10));
            tablet.addValue("message_time", rowIndex,
                    Binary.valueOf(new java.text.SimpleDateFormat("HH:mm:ss").format(new java.util.Date(timestamp))));
            tablet.addValue("to_count_info", rowIndex, (int) (packetSequence % 15));
            tablet.addValue("track_cond_cnt", rowIndex, (int) (packetSequence % 25));
            tablet.addValue("track_cond_info", rowIndex, Binary.valueOf("TrackCond" + packetSequence));
            tablet.addValue("train_length_info_sts", rowIndex, Binary.valueOf("LengthSTS" + (packetSequence % 3)));
            tablet.addValue("train_section_type", rowIndex, Binary.valueOf("Section" + (packetSequence % 4)));
            tablet.addValue("trn_len_info_type", rowIndex, Binary.valueOf("LenType" + (packetSequence % 3)));
            tablet.addValue("tsr_count", rowIndex, (int) (packetSequence % 20));
            tablet.addValue("tsr_info", rowIndex, Binary.valueOf("TSR" + packetSequence));
            tablet.addValue("tsr_status", rowIndex, Binary.valueOf((packetSequence % 2 == 0) ? "ACTIVE" : "INACTIVE"));
            tablet.addValue("type_of_signal", rowIndex, Binary.valueOf("SignalType" + (packetSequence % 3)));
        }

        // Helper method to calculate base time (6 months ago from current time)
        public static long getBaseTimeMonthsAgo(int months) {
            return System.currentTimeMillis() - (months * 30L * 24 * 60 * 60 * 1000L);
        }

        // Cleanup method
        public void closeSession() {
            if (session != null) {
                try {
                    session.close();
                    log.info("IoTDB session closed successfully.");
                } catch (Exception e) {
                    log.error("Error closing IoTDB session: {}", e.getMessage(), e);
                }
            }
        }

        // Getter methods for current configuration
        public long getTotalRecordsV5() {
            return totalRecordsV5;
        }

        public int getBatchSizeV5() {
            return batchSizeV5;
        }

        public int getNumThreadsV5() {
            return numThreadsV5;
        }

        public int getNumStations() {
            return numStations;
        }

        public int getTimeoutMinutes() {
            return timeoutMinutes;
        }

        public long getPacketIntervalMs() {
            return packetIntervalMs;
        }

        public long getCurrentRecordsInserted() {
            return recordsInserted.get();
        }

        public void resetRecordsCounter() {
            recordsInserted.set(0);
        }

        // Method to check session health
        public boolean isSessionHealthy() {
            if (session == null) {
                return false;
            }
            try {
                session.executeQueryStatement("SHOW DATABASES");
                return true;
            } catch (Exception e) {
                log.warn("Session health check failed: {}", e.getMessage());
                return false;
            }
        }

        // Method to recreate session if needed
        public void recreateSession() {
            if (session != null) {
                try {
                    session.close();
                } catch (Exception e) {
                    log.warn("Error closing existing session during recreation: {}", e.getMessage());
                }
            }

            try {
                session = new Session("localhost", 6667, "root", "root");
                session.open();
                log.info("IoTDB session recreated successfully.");
            } catch (IoTDBConnectionException e) {
                log.error("Failed to recreate IoTDB session: {}", e.getMessage(), e);
                session = null;
            }
        }

        // Method to execute the query for all columns from kavach_event_template
        public List<QueryResponse> queryTrainData(String startTime, String endTime, int limit) {
            List<QueryResponse> results = new ArrayList<>();
            
            if (session == null) {
                log.warn("IoTDB session is not initialized. Query skipped.");
                return results;
            }

            try {
                String sql = String.format(
                    "SELECT * FROM root.db.Kavach.TrainRRI.Station_* " +
                    "WHERE time >= %s AND time < %s LIMIT %d",
                    startTime, endTime, limit
                );
                
                log.info("Executing query: {}", sql);
                SessionDataSet dataSet = session.executeQueryStatement(sql);
                
                while (dataSet.hasNext()) {
                    var record = dataSet.next();
                    long timestamp = record.getTimestamp();
                    
                    // Extract device ID from the path
                    String deviceId = "Unknown";
                    if (record.getFields().size() > 0) {
                        String path = record.getFields().get(0).toString();
                        if (path.contains("Station_")) {
                            int start = path.indexOf("Station_") + 8;
                            int end = path.indexOf(".", start);
                            if (end == -1) end = path.length();
                            deviceId = path.substring(start, end);
                        }
                    }
                    
                    // Create QueryResponse with basic fields
                    QueryResponse response = new QueryResponse();
                    response.setTimestamp(timestamp);
                    response.setDeviceId(deviceId);
                    
                    // Extract values from the record fields
                    for (int i = 0; i < record.getFields().size(); i++) {
                        var field = record.getFields().get(i);
                        if (field != null) {
                            String fieldName = field.toString().toLowerCase();
                            
                            // Map field names to response properties
                            if (fieldName.contains("authorized_speed")) {
                                response.setAuthorizedSpeed(field.getIntV());
                            } else if (fieldName.contains("current_sig_aspect")) {
                                response.setCurrentSigAspect(field.getStringValue());
                            } else if (fieldName.contains("adj_loc_dir")) {
                                response.setAdjLocDir(field.getStringValue());
                            }
                            // Add more field mappings as needed
                        }
                    }
                    
                    results.add(response);
                }
                
                dataSet.close();
                log.info("Query completed. Retrieved {} records.", results.size());
                
            } catch (IoTDBConnectionException | StatementExecutionException e) {
                log.error("Error executing query: {}", e.getMessage(), e);
            } catch (Exception e) {
                log.error("Unexpected error during query: {}", e.getMessage(), e);
            }
            
            return results;
        }
    }
// }