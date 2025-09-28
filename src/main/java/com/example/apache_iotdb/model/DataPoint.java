package com.example.apache_iotdb.model;

import lombok.Data;

@Data
public class DataPoint {
    private long timestamp;
    private String deviceId;
    private Object[] values; // Array to hold all 80 measurement values
}
