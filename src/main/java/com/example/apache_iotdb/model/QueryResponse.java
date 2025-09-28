package com.example.apache_iotdb.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class QueryResponse {
    private long timestamp;
    private String deviceId;
    
    // All columns from kavach_event_template
    private Integer absLocCorrection;
    private String absLocReset;
    private Integer adjLineCnt;
    private String adjLocDir;
    private Integer apprStnIlcIbsId;
    private Integer approachingSignalDistance;
    private String authorityType;
    private Integer authorizedSpeed;
    private Integer borderRfidTag;
    private String classifiedSpeedInfo;
    private String crc;
    private String createdAt;
    private String currentSigAspect;
    private String messageDate;
    private Integer distDupTag;
    private String dstLocoSos;
    private Integer frameNumber;
    private String frameOffset;
    private Integer gpCountInfo;
    private String gradientInfo;
    private String lcInfo;
    private String lineName;
    private String lineNumber;
    private Integer lmCountInfo;
    private Integer maWrtSig;
    private String macCode;
    private Integer messageLength;
    private Integer messageSequence;
    private Integer newMa;
    private String nextSigAspect;
    private String nextStnComm;
    private Integer nmsSystemId;
    private Integer onboardKavachIdentity;
    private Integer packetMessageLength;
    private Integer packetMessageSequence;
    private String packetName;
    private Integer receiverIdentifier;
    private Integer refFrameNumTlm;
    private Integer refOffsetIntTlm;
    private Integer refProfileId;
    private String reqShortenMa;
    private String rfidInfoList;
    private Integer routeRfidCnt;
    private String selfTinList;
    private Integer senderIdentifier;
    private Integer signalOv;
    private String specificProtocol;
    private String speedInfo;
    private Integer sspCountInfo;
    private Integer startDistToLocReset;
    private Integer stationaryKavachId;
    private String stopSignal;
    private Integer subPacketLengthTsrp;
    private String subPacketTsrp;
    private Integer subPktLenGp;
    private Integer subPktLenLc;
    private Integer subPktLenMa;
    private Integer subPktLenSsp;
    private Integer subPktLenTcp;
    private Integer subPktLenTsp;
    private Integer subPktLenTag;
    private String subPktType;
    private String subPktTypeGp;
    private String subPktTypeLc;
    private String subPktTypeSsp;
    private String subPktTypeTcp;
    private String subPktTypeTsp;
    private String subPktTypeTag;
    private Integer systemVersion;
    private String messageTime;
    private Integer toCountInfo;
    private Integer trackCondCnt;
    private String trackCondInfo;
    private String trainLengthInfoSts;
    private String trainSectionType;
    private String trnLenInfoType;
    private Integer tsrCount;
    private String tsrInfo;
    private String tsrStatus;
    private String typeOfSignal;
}
