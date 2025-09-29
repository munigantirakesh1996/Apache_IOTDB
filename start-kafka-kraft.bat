@echo off
echo ========================================
echo Starting Kafka in KRaft mode for 6000 msg/sec
echo ========================================

REM Navigate to Kafka directory
cd kafka_2.13-3.9.1

REM Create logs directory if it doesn't exist
if not exist "logs" mkdir logs

REM Start Kafka server in KRaft mode with optimized configuration
echo Starting Kafka server with high-performance configuration...
echo - Max poll records: 6000
echo - Network threads: 8
echo - IO threads: 16
echo - Socket buffers: 1MB
echo - Partitions: 4
echo ========================================

bin\windows\kafka-server-start.bat config\kraft\server.properties

pause
