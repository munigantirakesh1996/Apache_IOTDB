package com.example.apache_iotdb.model;

import java.time.Instant;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonProperty;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Model class for Kafka messages that will be processed and inserted into IoTDB
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class KafkaMessage {
    
    @JsonProperty("messageId")
    private String messageId;
    
    @JsonProperty("timestamp")
    private long timestamp;
    
    @JsonProperty("deviceId")
    private String deviceId;
    
    @JsonProperty("sensorType")
    private String sensorType;
    
    @JsonProperty("measurements")
    private Map<String, Object> measurements;
    
    @JsonProperty("metadata")
    private Map<String, String> metadata;
    
    @JsonProperty("quality")
    private String quality;
    
    @JsonProperty("source")
    private String source;
    
    /**
     * Create a KafkaMessage with current timestamp
     */
    public static KafkaMessage createWithCurrentTime(String messageId, String deviceId, 
                                                   String sensorType, Map<String, Object> measurements) {
        return new KafkaMessage(
            messageId,
            Instant.now().toEpochMilli(),
            deviceId,
            sensorType,
            measurements,
            Map.of("created_at", Instant.now().toString()),
            "GOOD",
            "kafka-producer"
        );
    }
    
    /**
     * Create a test message for IoTDB insertion
     */
    public static KafkaMessage createTestMessage(int index, String deviceId) {
        Map<String, Object> measurements = Map.of(
            "temperature", 20.0 + (Math.random() * 10),
            "humidity", 45.0 + (Math.random() * 20),
            "pressure", 1013.25 + (Math.random() * 10),
            "vibration", Math.random() * 100,
            "status", index % 2 == 0 ? "ACTIVE" : "STANDBY"
        );
        
        return createWithCurrentTime(
            "msg_" + String.format("%06d", index),
            deviceId,
            "environmental_sensor",
            measurements
        );
    }
    
    /**
     * Create real-time IoTDB test message based on existing IoTDB structure
     * This generates data similar to the IoTDB6000RPS service
     */
    public static KafkaMessage createRealTimeIoTDBMessage(int index, String deviceId) {
        // Add index to timestamp to ensure uniqueness
        long currentTime = System.currentTimeMillis() + index;
        
        Map<String, Object> measurements = new java.util.HashMap<>();
        measurements.put("abs_loc_correction", index % 100);
        measurements.put("abs_loc_reset", (index % 2 == 0) ? "Y" : "N");
        measurements.put("adj_line_cnt", index % 10);
        measurements.put("adj_loc_dir", "Dir" + (index % 2));
        measurements.put("appr_stn_ilc_ibs_id", index % 1000);
        measurements.put("approaching_signal_distance", 100 + (index % 500));
        measurements.put("authority_type", "Type" + (index % 3));
        measurements.put("authorized_speed", 50 + (index % 150));
        measurements.put("border_rfid_tag", index % 10000);
        measurements.put("classified_speed_info", "SpeedClass" + (index % 5));
        measurements.put("current_sig_aspect", "Aspect" + (index % 4));
        measurements.put("dist_dup_tag", index % 200);
        measurements.put("dst_loco_sos", (index % 2 == 0) ? "SOS_ON" : "SOS_OFF");
        measurements.put("frame_number", index);
        measurements.put("frame_offset", "Offset" + (index % 10));
        measurements.put("gp_count_info", index % 50);
        measurements.put("gradient_info", "Gradient" + (index % 6));
        measurements.put("lc_info", "LC" + (index % 8));
        measurements.put("line_name", "Line" + (index % 10));
        measurements.put("line_number", "L" + (index % 100));
        measurements.put("lm_count_info", index % 20);
        measurements.put("ma_wrt_sig", 200 + (index % 300));
        measurements.put("mac_code", "MAC" + index);
        measurements.put("message_length", 100 + (index % 50));
        measurements.put("message_sequence", index);
        measurements.put("new_ma", 300 + (index % 200));
        measurements.put("next_sig_aspect", "NextAspect" + (index % 4));
        measurements.put("next_stn_comm", "Comm" + (index % 5));
        measurements.put("nms_system_id", index % 1000);
        measurements.put("onboard_kavach_identity", 1000 + (index % 1000));
        measurements.put("packet_message_length", 50 + (index % 50));
        measurements.put("packet_name", "Packet" + index);
        measurements.put("receiver_identifier", 2000 + (index % 1000));
        measurements.put("ref_frame_num_tlm", index % 500);
        measurements.put("ref_offset_int_tlm", index % 100);
        measurements.put("ref_profile_id", index % 200);
        measurements.put("req_shorten_ma", (index % 2 == 0) ? "YES" : "NO");
        measurements.put("rfid_info_list", "RFIDList" + index);
        measurements.put("route_rfid_cnt", index % 30);
        measurements.put("self_tin_list", "TIN" + index);
        measurements.put("sender_identifier", 3000 + (index % 1000));
        measurements.put("signal_ov", index % 100);
        measurements.put("specific_protocol", "Protocol" + (index % 3));
        measurements.put("speed_info", "Speed" + (index % 10));
        measurements.put("ssp_count_info", index % 40);
        measurements.put("start_dist_to_loc_reset", 50 + (index % 200));
        measurements.put("stationary_kavach_id", 4000 + (index % 1000));
        measurements.put("stop_signal", (index % 2 == 0) ? "STOP" : "GO");
        measurements.put("sub_packet_length_tsrp", 20 + (index % 30));
        measurements.put("sub_packet_tsrp", "TSRP" + index);
        measurements.put("sub_pkt_len_gp", 10 + (index % 20));
        measurements.put("sub_pkt_len_lc", 15 + (index % 25));
        measurements.put("sub_pkt_len_ma", 25 + (index % 25));
        measurements.put("sub_pkt_len_ssp", 30 + (index % 20));
        measurements.put("sub_pkt_len_tcp", 35 + (index % 25));
        measurements.put("sub_pkt_len_tsp", 40 + (index % 20));
        measurements.put("sub_pkt_len_tag", 45 + (index % 25));
        measurements.put("sub_pkt_type", "Type" + (index % 5));
        measurements.put("system_version", 1 + (index % 3));
        measurements.put("message_time", java.time.Instant.now().toString());
        measurements.put("to_count_info", index % 15);
        measurements.put("track_cond_cnt", index % 25);
        measurements.put("track_cond_info", "TrackCond" + (index % 8));
        measurements.put("train_length_info_sts", "TrainLen" + (index % 5));
        measurements.put("train_section_type", "Section" + (index % 4));
        measurements.put("trn_len_info_type", "LenType" + (index % 3));
        measurements.put("tsr_count", index % 35);
        measurements.put("tsr_info", "TSR" + (index % 12));
        measurements.put("tsr_status", "Status" + (index % 3));
        measurements.put("type_of_signal", "Signal" + (index % 6));
        
        Map<String, String> metadata = Map.of(
            "created_at", java.time.Instant.now().toString(),
            "device_path", "root.db.Kavach.TrainRRI.Station_101",
            "message_date", java.time.LocalDate.now().toString(),
            "source", "kafka-realtime-producer"
        );
        
        return new KafkaMessage(
            "iotdb_msg_" + String.format("%06d", index),
            currentTime,
            deviceId,
            "kavach_train_sensor",
            measurements,
            metadata,
            "GOOD",
            "realtime-iotdb-producer"
        );
    }
}
