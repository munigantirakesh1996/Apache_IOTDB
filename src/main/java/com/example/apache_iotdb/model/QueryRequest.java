package com.example.apache_iotdb.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class QueryRequest {
    private String startDate;
    private String endDate;
    private Long cursor;
    private Integer limit;
    private String countColumn;
    private Integer groupByLevel;
    private String column; // For distinct values query - single column
    private Integer distinctLimit; // For distinct values query limit
    
    // For validation
    public void setDefaults() {
        if (startDate == null || startDate.trim().isEmpty()) {
            startDate = "2025-07-01";
        }
        if (endDate == null || endDate.trim().isEmpty()) {
            endDate = "2025-08-20";
        }
        if (limit == null || limit <= 0) {
            limit = 1000;
        }
        if (countColumn == null || countColumn.trim().isEmpty()) {
            countColumn = "message_date";
        }
        if (groupByLevel == null || groupByLevel <= 0) {
            groupByLevel = 3;
        }
        if (distinctLimit == null || distinctLimit <= 0) {
            distinctLimit = 1000;
        }
        if (column == null || column.trim().isEmpty()) {
            column = "message_date";
        }
    }
}
