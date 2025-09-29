@echo off
echo ========================================
echo Testing Database Count Logging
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
echo Step 5: Waiting 15 seconds for processing...
timeout /t 15 /nobreak

echo.
echo Step 6: Checking final database count...
curl -X GET "http://localhost:8080/rest/v1/query" -H "Content-Type: application/json" -d "{\"sql\": \"SELECT COUNT(*) FROM root.db.Kavach.TrainRRI.Station_100\"}"

echo.
echo ========================================
echo Test completed! Check the logs for:
echo - Database count BEFORE insertion
echo - Database count AFTER insertion  
echo - Actual records added
echo ========================================
pause
