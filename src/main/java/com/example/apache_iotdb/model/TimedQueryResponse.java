package com.example.apache_iotdb.model;

import java.time.LocalDateTime;
import java.util.List;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class TimedQueryResponse {
    private String status;
    private String message;
    private LocalDateTime queryStartTime;
    private LocalDateTime queryEndTime;
    private long executionTimeMs;
    private long executionTimeNanos;
    private int totalRecords;
    private List<KavachQueryResult> results;
    private List<String> stringResults; // For distinct values query
    
    // For cursor-based pagination
    private Long lastTimestamp;
    private Integer pageSize;
    private Boolean hasNextPage;
    
    @Data
    @Builder
    @AllArgsConstructor
    @NoArgsConstructor
    public static class KavachQueryResult {
        private long timestamp;
        private String deviceId;
        private String messageDate;
        private String messageTime;
        private Integer stationaryKavachId;
        private Integer messageSequence;
        private Integer nmsSystemId;
        private Integer systemVersion;
        private String packetName;
        private Integer senderIdentifier;
        private Integer receiverIdentifier;
        private Integer packetMessageLength;
        private Integer frameNumber;
        private Integer packetMessageSequence;
        private Integer borderRfidTag;
        private Integer onboardKavachIdentity;
        private String subPktType;
        private Integer subPktLenMa;
        private String frameOffset;
        private String dstLocoSos;
        private String trainSectionType;
        private String lineNumber;
        private String lineName;
        private String typeOfSignal;
        private Integer signalOv;
        private String stopSignal;
        private String currentSigAspect;
        private String nextSigAspect;
        private String authorityType;
        private Integer approachingSignalDistance;
        private Integer authorizedSpeed;
        private Integer maWrtSig;
        private String reqShortenMa;
        private Integer newMa;
        private String trainLengthInfoSts;
        private String trnLenInfoType;
        private Integer refFrameNumTlm;
        private Integer refOffsetIntTlm;
        private String nextStnComm;
        private Integer apprStnIlcIbsId;
        private String macCode;
        private String crc;
    }
}
