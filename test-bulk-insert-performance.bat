@echo off
echo ========================================
echo Testing Bulk Insert Performance
echo ========================================
echo.

echo 1. Starting Kafka in KRaft mode...
call start-kafka-kraft.bat
timeout /t 5 /nobreak > nul

echo.
echo 2. Producing 6,000 real-time IoTDB messages...
curl -X POST http://localhost:9095/api/kafka-iotdb/produce-6000-realtime-iotdb-messages
echo.

echo 3. Starting high-performance consumer with native tablet API...
curl -X POST http://localhost:9095/api/kafka-iotdb/start-high-performance-consumption
echo.

echo 4. Waiting for processing to complete...
timeout /t 30 /nobreak > nul

echo.
echo 5. Checking performance metrics...
curl -X GET http://localhost:9095/api/kafka-iotdb/performance-metrics
echo.

echo.
echo ========================================
echo Test completed! Check logs for:
echo - Bulk insert results: Success=X, Errors=Y
echo - Database count differences
echo - Performance improvements
echo ========================================
pause
