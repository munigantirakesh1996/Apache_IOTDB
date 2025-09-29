-- Complete IoTDB Query to Check All Stations for Recent Data
-- Run these queries in IoTDB CLI or Web Interface

-- 1. Check if any station has recent data (last 1 hour)
SELECT 
    device_name,
    COUNT(*) as record_count,
    MIN(time) as earliest_time,
    MAX(time) as latest_time
FROM root.db.Kavach.TrainRRI.Station_*
WHERE time >= '2025-09-29 05:00:00'
GROUP BY device_name
ORDER BY record_count DESC
LIMIT 20;

-- 2. Check Station_100 specifically (your target station)
SELECT COUNT(*) as total_records FROM root.db.Kavach.TrainRRI.Station_100;

-- 3. Check recent data in Station_100
SELECT * FROM root.db.Kavach.TrainRRI.Station_100 
ORDER BY time DESC 
LIMIT 10;

-- 4. Check specific measurements in Station_100
SELECT 
    abs_loc_correction, 
    frame_number, 
    message_sequence,
    time
FROM root.db.Kavach.TrainRRI.Station_100 
ORDER BY time DESC 
LIMIT 10;

-- 5. Check data count by measurement in Station_100
SELECT COUNT(*) as abs_loc_correction_count FROM root.db.Kavach.TrainRRI.Station_100.abs_loc_correction;
SELECT COUNT(*) as frame_number_count FROM root.db.Kavach.TrainRRI.Station_100.frame_number;
SELECT COUNT(*) as message_sequence_count FROM root.db.Kavach.TrainRRI.Station_100.message_sequence;

-- 6. Check time range of data in Station_100
SELECT 
    MIN(time) as earliest_time,
    MAX(time) as latest_time,
    COUNT(*) as total_records
FROM root.db.Kavach.TrainRRI.Station_100;

-- 7. Check if any station has data from your test time
SELECT 
    device_name,
    COUNT(*) as record_count
FROM root.db.Kavach.TrainRRI.Station_*
WHERE time >= '2025-09-29 05:59:00' AND time <= '2025-09-29 06:10:00'
GROUP BY device_name
ORDER BY record_count DESC;

-- 8. Check all time series for Station_100
SHOW TIMESERIES root.db.Kavach.TrainRRI.Station_100;

-- 9. Check if Station_100 exists
SHOW DEVICES root.db.Kavach.TrainRRI.Station_100;
