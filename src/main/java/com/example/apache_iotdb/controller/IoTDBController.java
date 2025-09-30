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
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.example.apache_iotdb.model.QueryRequest;
import com.example.apache_iotdb.model.QueryResponse;
import com.example.apache_iotdb.model.TimedQueryResponse;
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
    
    @GetMapping("/query-kavach-trainrri-timed")
    public ResponseEntity<TimedQueryResponse> queryKavachTrainRRIWithTiming(
            @RequestParam(defaultValue = "2025-07-01") String startDate,
            @RequestParam(defaultValue = "2025-08-20") String endDate) {
        // NOTE: This endpoint only returns timing information and record count
        // No actual data is stored in memory for performance with large datasets
        
        try {
            // Execute the timed query
            TimedQueryResponse response = optimizedIoTDBService.executeKavachTrainRRIQuery(startDate, endDate);
            
            if ("success".equals(response.getStatus())) {
                return ResponseEntity.ok(response);
            } else {
                return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(response);
            }
            
        } catch (Exception e) {
            // Create error response with timing information
            TimedQueryResponse errorResponse = TimedQueryResponse.builder()
                    .status("error")
                    .message("API endpoint error: " + e.getMessage())
                    .queryStartTime(java.time.LocalDateTime.now())
                    .queryEndTime(java.time.LocalDateTime.now())
                    .executionTimeMs(0)
                    .executionTimeNanos(0)
                    .totalRecords(0)
                    .results(new java.util.ArrayList<>())
                    .build();
                    
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
    
    @GetMapping("/query-kavach-trainrri-paginated")
    public ResponseEntity<TimedQueryResponse> queryKavachTrainRRIPaginated(
            @RequestParam(defaultValue = "2025-07-01") String startDate,
            @RequestParam(defaultValue = "2025-08-20") String endDate,
            @RequestParam(required = false) Long cursor,
            @RequestParam(defaultValue = "1000") Integer limit) {
        
        try {
            // Execute the paginated query using cursor-based approach
            TimedQueryResponse response = optimizedIoTDBService.executeKavachTrainRRIQueryPaginated(
                startDate, endDate, cursor, limit);
            
            if ("success".equals(response.getStatus())) {
                // Add pagination metadata
                response.setPageSize(limit);
                response.setHasNextPage(response.getTotalRecords() >= limit);
                return ResponseEntity.ok(response);
            } else {
                return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(response);
            }
            
        } catch (Exception e) {
            // Create error response with timing information
            TimedQueryResponse errorResponse = TimedQueryResponse.builder()
                    .status("error")
                    .message("Paginated query API error: " + e.getMessage())
                    .queryStartTime(java.time.LocalDateTime.now())
                    .queryEndTime(java.time.LocalDateTime.now())
                    .executionTimeMs(0)
                    .executionTimeNanos(0)
                    .totalRecords(0)
                    .results(new java.util.ArrayList<>())
                    .pageSize(limit)
                    .hasNextPage(false)
                    .build();
                    
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
    
    // ========== COUNT QUERY API ==========
    
    @GetMapping("/query-kavach-trainrri-count")
    public ResponseEntity<TimedQueryResponse> queryKavachTrainRRICount(
            @RequestParam(defaultValue = "2025-07-01") String startDate,
            @RequestParam(defaultValue = "2025-08-20") String endDate,
            @RequestParam(defaultValue = "message_date") String countColumn,
            @RequestParam(defaultValue = "3") Integer groupByLevel) {
        
        try {
            // Execute the count query
            TimedQueryResponse response = optimizedIoTDBService.executeKavachTrainRRICountQuery(
                startDate, endDate, countColumn, groupByLevel);
            
            if ("success".equals(response.getStatus())) {
                // Extract total count from the single result
                Integer messageSeq = response.getResults() != null && !response.getResults().isEmpty() ? 
                    response.getResults().get(0).getMessageSequence() : null;
                long totalCount = messageSeq != null ? messageSeq : 0;
                
                System.out.println("GET Count Response: Status=" + response.getStatus() + 
                    ", Total Count=" + totalCount + 
                    ", DB Time=" + response.getExecutionTimeMs() + "ms");
                
                return ResponseEntity.ok(response);
            } else {
                return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(response);
            }
            
        } catch (Exception e) {
            TimedQueryResponse errorResponse = TimedQueryResponse.builder()
                    .status("error")
                    .message("Count query API error: " + e.getMessage())
                    .queryStartTime(java.time.LocalDateTime.now())
                    .queryEndTime(java.time.LocalDateTime.now())
                    .executionTimeMs(0)
                    .executionTimeNanos(0)
                    .totalRecords(0)
                    .results(new java.util.ArrayList<>())
                    .build();
                    
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
 
    // @GetMapping("/query-kavach-trainrri-distinct")
    // public ResponseEntity<TimedQueryResponse> queryKavachTrainRRIDistinct(
    //         @RequestParam(defaultValue = "2025-07-01") String startDate,
    //         @RequestParam(defaultValue = "2025-08-20") String endDate,
    //         @RequestParam(defaultValue = "message_date") String column,
    //         @RequestParam(defaultValue = "1000") Integer limit) {
        
    //     try {
    //         // Execute the distinct values query for single column
    //         TimedQueryResponse response = optimizedIoTDBService.executeKavachTrainRRIDistinctQuerySingle(
    //             startDate, endDate, column, limit);
            
    //         if ("success".equals(response.getStatus())) {
    //             System.out.println("GET Distinct Response: Status=" + response.getStatus() + 
    //                 ", Column=" + column +
    //                 ", DB Time=" + response.getExecutionTimeMs() + "ms");
                
    //             return ResponseEntity.ok(response);
    //         } else {
    //             return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(response);
    //         }
            
    //     } catch (Exception e) {
    //         TimedQueryResponse errorResponse = TimedQueryResponse.builder()
    //                 .status("error")
    //                 .message("Distinct values query API error: " + e.getMessage())
    //                 .queryStartTime(java.time.LocalDateTime.now())
    //                 .queryEndTime(java.time.LocalDateTime.now())
    //                 .executionTimeMs(0)
    //                 .executionTimeNanos(0)
    //                 .totalRecords(0)
    //                 .results(new java.util.ArrayList<>())
    //                 .build();
                    
    //         return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
    //     }
    // }



    // ========== POST ENDPOINTS WITH PAYLOADS ==========
    
    @PostMapping("/query-kavach-trainrri-timed")
    public ResponseEntity<TimedQueryResponse> queryKavachTrainRRIWithTimingPost(
            @RequestBody QueryRequest request) {
        
        long apiStartTime = System.nanoTime();
        
        try {
            // Validate and set defaults if needed
            if (request == null) {
                request = new QueryRequest();
            }
            request.setDefaults();
            
            // Log the incoming request for debugging
            System.out.println("POST /query-kavach-trainrri-timed - Request: " + 
                "startDate=" + request.getStartDate() + ", endDate=" + request.getEndDate());
            
            // Execute the timed query with enhanced response capture
            TimedQueryResponse response = optimizedIoTDBService.executeKavachTrainRRIQuery(
                request.getStartDate(), request.getEndDate());
            
            // Add API processing time to the response
            long apiProcessingTime = (System.nanoTime() - apiStartTime) / 1_000_000;
            
            if ("success".equals(response.getStatus())) {
                // Enhance the message with API processing info
                String enhancedMessage = response.getMessage() + 
                    String.format(" | API Processing: %dms", apiProcessingTime);
                response.setMessage(enhancedMessage);
                
                System.out.println("POST Response: Status=" + response.getStatus() + 
                    ", DB Time=" + response.getExecutionTimeMs() + "ms" +
                    ", API Time=" + apiProcessingTime + "ms" +
                    " (No object mapping - raw query execution only)");
                
                return ResponseEntity.ok(response);
            } else {
                System.err.println("POST Query failed: " + response.getMessage());
                return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(response);
            }
            
        } catch (Exception e) {
            long apiProcessingTime = (System.nanoTime() - apiStartTime) / 1_000_000;
            
            System.err.println("POST API Exception: " + e.getMessage());
            // Log the exception details for debugging
            
            TimedQueryResponse errorResponse = TimedQueryResponse.builder()
                    .status("error")
                    .message(String.format("Timed query POST API error: %s | API Processing: %dms", 
                        e.getMessage(), apiProcessingTime))
                    .queryStartTime(java.time.LocalDateTime.now())
                    .queryEndTime(java.time.LocalDateTime.now())
                    .executionTimeMs(0)
                    .executionTimeNanos(0)
                    .totalRecords(0)
                    .results(new java.util.ArrayList<>())
                    .hasNextPage(false)
                    .build();
                    
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
    
    @PostMapping("/query-kavach-trainrri-paginated")
    public ResponseEntity<TimedQueryResponse> queryKavachTrainRRIPaginatedPost(
            @RequestBody QueryRequest request) {
        
        try {
            // Set defaults if needed
            request.setDefaults();
            
            // Execute the paginated query
            TimedQueryResponse response = optimizedIoTDBService.executeKavachTrainRRIQueryPaginated(
                request.getStartDate(), request.getEndDate(), request.getCursor(), request.getLimit());
            
            if ("success".equals(response.getStatus())) {
                // Add pagination metadata
                response.setPageSize(request.getLimit());
                // No record count available for hasNextPage logic, use cursor presence
                response.setHasNextPage(response.getLastTimestamp() != null);
                
                System.out.println("POST Paginated Response: Status=" + response.getStatus() + 
                    ", DB Time=" + response.getExecutionTimeMs() + "ms" +
                    ", Cursor=" + response.getLastTimestamp() +
                    " (No object mapping - raw query execution only)");
                
                return ResponseEntity.ok(response);
            } else {
                return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(response);
            }
            
        } catch (Exception e) {
            TimedQueryResponse errorResponse = TimedQueryResponse.builder()
                    .status("error")
                    .message("Paginated query POST API error: " + e.getMessage())
                    .queryStartTime(java.time.LocalDateTime.now())
                    .queryEndTime(java.time.LocalDateTime.now())
                    .executionTimeMs(0)
                    .executionTimeNanos(0)
                    .totalRecords(0)
                    .results(new java.util.ArrayList<>())
                    .pageSize(request.getLimit())
                    .hasNextPage(false)
                    .build();
                    
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
    
    @PostMapping("/query-kavach-trainrri-count")
    public ResponseEntity<TimedQueryResponse> queryKavachTrainRRICountPost(
            @RequestBody QueryRequest request) {
        
        try {
            // Set defaults if needed
            request.setDefaults();
            
            // Execute the count query
            TimedQueryResponse response = optimizedIoTDBService.executeKavachTrainRRICountQuery(
                request.getStartDate(), request.getEndDate(), request.getCountColumn(), request.getGroupByLevel());
            
            if ("success".equals(response.getStatus())) {
                // Extract total count from the single result
                Integer messageSeq = response.getResults() != null && !response.getResults().isEmpty() ? 
                    response.getResults().get(0).getMessageSequence() : null;
                long totalCount = messageSeq != null ? messageSeq : 0;
                
                System.out.println("POST Count Response: Status=" + response.getStatus() + 
                    ", Total Count=" + totalCount + 
                    ", DB Time=" + response.getExecutionTimeMs() + "ms");
                
                return ResponseEntity.ok(response);
            } else {
                return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(response);
            }
            
        } catch (Exception e) {
            TimedQueryResponse errorResponse = TimedQueryResponse.builder()
                    .status("error")
                    .message("Count query POST API error: " + e.getMessage())
                    .queryStartTime(java.time.LocalDateTime.now())
                    .queryEndTime(java.time.LocalDateTime.now())
                    .executionTimeMs(0)
                    .executionTimeNanos(0)
                    .totalRecords(0)
                    .results(new java.util.ArrayList<>())
                    .build();
                    
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
    
    // ========== DISTINCT VALUES QUERY API ==========
    
    @PostMapping("/query-kavach-trainrri-distinct")
    public ResponseEntity<TimedQueryResponse> queryKavachTrainRRIDistinctPost(
            @RequestBody QueryRequest request) {

        try {
            // Set defaults if needed
            if (request == null) {
                request = new QueryRequest();
            }
            request.setDefaults();

            // Log the incoming request for debugging
            System.out.println("POST /query-kavach-trainrri-distinct - Request: " +
                    "startDate=" + request.getStartDate() +
                    ", endDate=" + request.getEndDate() +
                    ", column=" + request.getColumn());

            // Execute the distinct values query for single column
            TimedQueryResponse response = optimizedIoTDBService.executeKavachTrainRRIDistinctQuerySingle(
                    request.getStartDate(), request.getEndDate(), request.getColumn(), null);

            if ("success".equals(response.getStatus())) {
                System.out.println("POST Distinct Response: Status=" + response.getStatus() +
                        ", Columns processed=" + response.getTotalRecords() +
                        ", DB Time=" + response.getExecutionTimeMs() + "ms");

                return ResponseEntity.ok(response);
            } else {
                System.err.println("POST Distinct Query failed: " + response.getMessage());
                return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(response);
            }

        } catch (Exception e) {
            System.err.println("POST Distinct API Exception: " + e.getMessage());

            TimedQueryResponse errorResponse = TimedQueryResponse.builder()
                    .status("error")
                    .message("Distinct values POST API error: " + e.getMessage())
                    .queryStartTime(java.time.LocalDateTime.now())
                    .queryEndTime(java.time.LocalDateTime.now())
                    .executionTimeMs(0)
                    .executionTimeNanos(0)
                    .totalRecords(0)
                    .results(new java.util.ArrayList<>())
                    .build();

            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }

}
