@echo off
echo Resetting Kafka Consumer Group to start fresh...

REM Reset consumer group to earliest offset
kafka_2.13-3.9.1\bin\windows\kafka-consumer-groups.bat --bootstrap-server 172.25.236.133:9092 --group iotdb-consumer-group --reset-offsets --to-earliest --topic iotdb-messages --execute

echo Consumer group reset completed!
echo Now you can run your test again.
pause
