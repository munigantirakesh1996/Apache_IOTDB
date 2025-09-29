@echo off
echo ========================================
echo Complete Kafka-IoTDB Test Process
echo ========================================

echo.
echo Step 1: Resetting Kafka Consumer Group...
kafka_2.13-3.9.1\bin\windows\kafka-consumer-groups.bat --bootstrap-server 172.25.236.133:9092 --group iotdb-consumer-group --reset-offsets --to-earliest --topic iotdb-messages --execute

echo.
echo Step 2: Starting Kafka Consumer (in background)...
start "Kafka Consumer" cmd /k "curl -X POST http://localhost:9095/api/kafka-iotdb/start-high-performance-consumer"

echo.
echo Step 3: Waiting 5 seconds for consumer to start...
timeout /t 5 /nobreak

echo.
echo Step 4: Sending 6,000 messages to Kafka...
curl -X POST http://localhost:9095/api/kafka-iotdb/produce-6000-realtime-iotdb-messages

echo.
echo Step 5: Waiting 10 seconds for processing...
timeout /t 10 /nobreak

echo.
echo Step 6: Checking consumer status...
curl -X GET http://localhost:9095/api/kafka-iotdb/consumer-status

echo.
echo ========================================
echo Test completed! Check IoTDB for data.
echo ========================================
pause
