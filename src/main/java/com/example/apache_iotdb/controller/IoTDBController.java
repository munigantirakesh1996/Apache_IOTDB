package com.example.apache_iotdb.controller;

import java.sql.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.example.apache_iotdb.model.QueryResponse;
import com.example.apache_iotdb.service.IoTDBService;

@RestController
@RequestMapping("/api")
public class IoTDBController {

    @Autowired
    private com.example.apache_iotdb.service.IoTDBService ioTDBService;

    @Autowired
    private com.example.apache_iotdb.service.IoTDB6000RPS ioTDB6000RPSService;
    
    @Autowired
    private com.example.apache_iotdb.service.OptimizedIoTDBService optimizedIoTDBService;
    
    @PostMapping("/insert-data")
    public String insertData() throws InterruptedException {
        
        // Use optimized service for better performance
        optimizedIoTDBService.insert6000RecordsOptimized();
        
        // Verify the insertion
        optimizedIoTDBService.verifyInsertedData();
        
        return "Data insertion completed for 6000 records using optimized service.";
    }
    
    // @PostMapping("/insert-data-legacy")
    // public String insertDataLegacy() throws InterruptedException {
        
    //     ioTDB6000RPSService.insertDataWithThreadsV4ForDuration(1); // Run for 1 second

    //     ioTDBService.insertBulkDataV5();
    //     // ioTDBService.insertDataWithThreadsV4();
    //     // ioTDBService.testConnectivityWithInsert();
    //     return "Data insertion triggered for 6000 devices using legacy service.";
    // }

    @PostMapping("/insert-data-legacy")
    public ResponseEntity<Map<String, Object>> insertDataLegacy() {
        try {
            // log.info("Starting legacy data insertion process...");
            
            // Run the 6000 RPS service for 1 second
            ioTDB6000RPSService.insertDataWithThreadsV4ForDuration(1);
            
            // Calculate base time (6 months ago) for Kavach data
            long baseTime = IoTDBService.getBaseTimeMonthsAgo(6);
            
            // Insert bulk Kavach TrainRRI data
            ioTDBService.insertBulkDataV5(baseTime);
            
            // Prepare response
            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("message", "Data insertion completed successfully");
            response.put("baseTime", new Date(baseTime).toString());
            response.put("totalRecordsInserted", ioTDBService.getCurrentRecordsInserted());
            response.put("stations", ioTDBService.getNumStations());
            response.put("packetInterval", ioTDBService.getPacketIntervalMs() + "ms");
            
            // log.info("Legacy data insertion completed successfully");
            return ResponseEntity.ok(response);
            
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            // log.error("Data insertion was interrupted: {}", e.getMessage(), e);
            
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "interrupted");
            errorResponse.put("message", "Data insertion was interrupted");
            errorResponse.put("recordsInserted", ioTDBService.getCurrentRecordsInserted());
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
            
        } catch (Exception e) {
            // log.error("Error during data insertion: {}", e.getMessage(), e);
            
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", "Data insertion failed: " + e.getMessage());
            errorResponse.put("recordsInserted", ioTDBService.getCurrentRecordsInserted());
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }

    @GetMapping("/query-train-data")
    public ResponseEntity<Map<String, Object>> queryTrainData(
            @RequestParam(defaultValue = "2025-09-26T00:00:00") String startTime,
            @RequestParam(defaultValue = "2025-09-28T00:00:00") String endTime,
            @RequestParam(defaultValue = "10") int limit) {
        
        try {
            List<QueryResponse> results = ioTDBService.queryTrainData(startTime, endTime, limit);
            
            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("message", "Query executed successfully");
            response.put("startTime", startTime);
            response.put("endTime", endTime);
            response.put("limit", limit);
            response.put("totalRecords", results.size());
            response.put("data", results);
            
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", "Query failed: " + e.getMessage());
            errorResponse.put("startTime", startTime);
            errorResponse.put("endTime", endTime);
            errorResponse.put("limit", limit);
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
}
