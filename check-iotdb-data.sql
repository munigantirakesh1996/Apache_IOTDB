-- IoTDB SQL Commands to Check Inserted Data
-- Run these commands in IoTDB CLI or Web Interface

-- 1. Check if the database exists
SHOW DATABASES;

-- 2. Check if the device exists
SHOW DEVICES;

-- 3. Check all time series for the device
SHOW TIMESERIES root.db.Kavach.TrainRRI.Station_101;

-- 4. Count total records inserted
SELECT COUNT(*) FROM root.db.Kavach.TrainRRI.Station_101;

-- 5. Check recent data (last 100 records)
SELECT * FROM root.db.Kavach.TrainRRI.Station_101 
ORDER BY time DESC 
LIMIT 100;

-- 6. Check specific measurements
SELECT abs_loc_correction, abs_loc_reset, adj_line_cnt, frame_number 
FROM root.db.Kavach.TrainRRI.Station_101 
ORDER BY time DESC 
LIMIT 10;

-- 7. Check data count by measurement
SELECT COUNT(*) FROM root.db.Kavach.TrainRRI.Station_101.abs_loc_correction;
SELECT COUNT(*) FROM root.db.Kavach.TrainRRI.Station_101.frame_number;

-- 8. Check time range of data
SELECT MIN(time), MAX(time) FROM root.db.Kavach.TrainRRI.Station_101;

-- 9. Check data quality
SELECT * FROM root.db.Kavach.TrainRRI.Station_101 
WHERE time >= '2025-09-29 05:59:55' AND time <= '2025-09-29 06:00:00'
ORDER BY time DESC 
LIMIT 20;
