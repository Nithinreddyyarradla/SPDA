package com.spda.utils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.time.Instant;
import java.util.List;
import java.util.Map;

public class SQLiteWriter implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(SQLiteWriter.class);

    private final Connection connection;
    private final String dbPath;

    public SQLiteWriter(String dbPath) throws SQLException {
        this.dbPath = dbPath;
        this.connection = DriverManager.getConnection("jdbc:sqlite:" + dbPath);
        this.connection.setAutoCommit(false);

        // Enable WAL mode for better concurrent access
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("PRAGMA journal_mode=WAL");
            stmt.execute("PRAGMA synchronous=NORMAL");
            stmt.execute("PRAGMA cache_size=10000");
        }

        initializeSchema();
        logger.info("SQLite database initialized at: {}", dbPath);
    }

    private void initializeSchema() throws SQLException {
        try (Statement stmt = connection.createStatement()) {

            // Raw sensor readings table
            stmt.execute("""
                CREATE TABLE IF NOT EXISTS raw_readings (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    sensor_id TEXT NOT NULL,
                    sensor_type TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    value REAL,
                    values_json TEXT,
                    latitude REAL,
                    longitude REAL,
                    altitude REAL,
                    unit TEXT,
                    quality REAL,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP
                )
            """);

            // Windowed metrics table
            stmt.execute("""
                CREATE TABLE IF NOT EXISTS windowed_metrics (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    sensor_id TEXT NOT NULL,
                    sensor_type TEXT NOT NULL,
                    window_start TEXT NOT NULL,
                    window_end TEXT NOT NULL,
                    window_type TEXT NOT NULL,
                    count INTEGER,
                    min_value REAL,
                    max_value REAL,
                    avg_value REAL,
                    sum_value REAL,
                    stddev_value REAL,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP
                )
            """);

            // Anomalies table
            stmt.execute("""
                CREATE TABLE IF NOT EXISTS anomalies (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    sensor_id TEXT NOT NULL,
                    sensor_type TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    value REAL,
                    expected_value REAL,
                    deviation REAL,
                    z_score REAL,
                    anomaly_type TEXT,
                    severity TEXT,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP
                )
            """);

            // Sensor health tracking table
            stmt.execute("""
                CREATE TABLE IF NOT EXISTS sensor_health (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    sensor_id TEXT NOT NULL,
                    sensor_type TEXT NOT NULL,
                    last_seen TEXT,
                    reading_count INTEGER DEFAULT 0,
                    anomaly_count INTEGER DEFAULT 0,
                    avg_quality REAL,
                    status TEXT DEFAULT 'active',
                    updated_at TEXT DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE(sensor_id)
                )
            """);

            // Create indexes for time-range queries
            stmt.execute("CREATE INDEX IF NOT EXISTS idx_raw_readings_timestamp ON raw_readings(timestamp)");
            stmt.execute("CREATE INDEX IF NOT EXISTS idx_raw_readings_sensor ON raw_readings(sensor_id, timestamp)");
            stmt.execute("CREATE INDEX IF NOT EXISTS idx_windowed_metrics_window ON windowed_metrics(window_start, window_end)");
            stmt.execute("CREATE INDEX IF NOT EXISTS idx_windowed_metrics_sensor ON windowed_metrics(sensor_id, window_start)");
            stmt.execute("CREATE INDEX IF NOT EXISTS idx_anomalies_timestamp ON anomalies(timestamp)");
            stmt.execute("CREATE INDEX IF NOT EXISTS idx_anomalies_sensor ON anomalies(sensor_id, timestamp)");

            connection.commit();
            logger.info("Database schema initialized");
        }
    }

    public void insertRawReading(String sensorId, String sensorType, Instant timestamp,
                                  Double value, String valuesJson, Double latitude,
                                  Double longitude, Double altitude, String unit, Double quality) throws SQLException {
        String sql = """
            INSERT INTO raw_readings
            (sensor_id, sensor_type, timestamp, value, values_json, latitude, longitude, altitude, unit, quality)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """;

        try (PreparedStatement pstmt = connection.prepareStatement(sql)) {
            pstmt.setString(1, sensorId);
            pstmt.setString(2, sensorType);
            pstmt.setString(3, timestamp.toString());
            pstmt.setObject(4, value);
            pstmt.setString(5, valuesJson);
            pstmt.setObject(6, latitude);
            pstmt.setObject(7, longitude);
            pstmt.setObject(8, altitude);
            pstmt.setString(9, unit);
            pstmt.setObject(10, quality);
            pstmt.executeUpdate();
        }
    }

    public void insertWindowedMetric(String sensorId, String sensorType,
                                      Instant windowStart, Instant windowEnd, String windowType,
                                      long count, double min, double max, double avg,
                                      double sum, double stddev) throws SQLException {
        String sql = """
            INSERT INTO windowed_metrics
            (sensor_id, sensor_type, window_start, window_end, window_type, count, min_value, max_value, avg_value, sum_value, stddev_value)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """;

        try (PreparedStatement pstmt = connection.prepareStatement(sql)) {
            pstmt.setString(1, sensorId);
            pstmt.setString(2, sensorType);
            pstmt.setString(3, windowStart.toString());
            pstmt.setString(4, windowEnd.toString());
            pstmt.setString(5, windowType);
            pstmt.setLong(6, count);
            pstmt.setDouble(7, min);
            pstmt.setDouble(8, max);
            pstmt.setDouble(9, avg);
            pstmt.setDouble(10, sum);
            pstmt.setDouble(11, stddev);
            pstmt.executeUpdate();
        }
    }

    public void insertAnomaly(String sensorId, String sensorType, Instant timestamp,
                               double value, double expectedValue, double deviation,
                               double zScore, String anomalyType, String severity) throws SQLException {
        String sql = """
            INSERT INTO anomalies
            (sensor_id, sensor_type, timestamp, value, expected_value, deviation, z_score, anomaly_type, severity)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """;

        try (PreparedStatement pstmt = connection.prepareStatement(sql)) {
            pstmt.setString(1, sensorId);
            pstmt.setString(2, sensorType);
            pstmt.setString(3, timestamp.toString());
            pstmt.setDouble(4, value);
            pstmt.setDouble(5, expectedValue);
            pstmt.setDouble(6, deviation);
            pstmt.setDouble(7, zScore);
            pstmt.setString(8, anomalyType);
            pstmt.setString(9, severity);
            pstmt.executeUpdate();
        }
    }

    public void updateSensorHealth(String sensorId, String sensorType, Instant lastSeen,
                                    long readingCount, long anomalyCount, double avgQuality,
                                    String status) throws SQLException {
        String sql = """
            INSERT INTO sensor_health (sensor_id, sensor_type, last_seen, reading_count, anomaly_count, avg_quality, status, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(sensor_id) DO UPDATE SET
                last_seen = excluded.last_seen,
                reading_count = reading_count + excluded.reading_count,
                anomaly_count = anomaly_count + excluded.anomaly_count,
                avg_quality = excluded.avg_quality,
                status = excluded.status,
                updated_at = CURRENT_TIMESTAMP
        """;

        try (PreparedStatement pstmt = connection.prepareStatement(sql)) {
            pstmt.setString(1, sensorId);
            pstmt.setString(2, sensorType);
            pstmt.setString(3, lastSeen.toString());
            pstmt.setLong(4, readingCount);
            pstmt.setLong(5, anomalyCount);
            pstmt.setDouble(6, avgQuality);
            pstmt.setString(7, status);
            pstmt.executeUpdate();
        }
    }

    public void batchInsertRawReadings(List<Map<String, Object>> readings) throws SQLException {
        String sql = """
            INSERT INTO raw_readings
            (sensor_id, sensor_type, timestamp, value, values_json, latitude, longitude, altitude, unit, quality)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """;

        try (PreparedStatement pstmt = connection.prepareStatement(sql)) {
            for (Map<String, Object> reading : readings) {
                pstmt.setString(1, (String) reading.get("sensor_id"));
                pstmt.setString(2, (String) reading.get("sensor_type"));
                pstmt.setString(3, reading.get("timestamp").toString());
                pstmt.setObject(4, reading.get("value"));
                pstmt.setString(5, (String) reading.get("values_json"));
                pstmt.setObject(6, reading.get("latitude"));
                pstmt.setObject(7, reading.get("longitude"));
                pstmt.setObject(8, reading.get("altitude"));
                pstmt.setString(9, (String) reading.get("unit"));
                pstmt.setObject(10, reading.get("quality"));
                pstmt.addBatch();
            }
            pstmt.executeBatch();
        }
    }

    public void commit() throws SQLException {
        connection.commit();
    }

    public void rollback() {
        try {
            connection.rollback();
        } catch (SQLException e) {
            logger.error("Rollback failed: {}", e.getMessage());
        }
    }

    public Connection getConnection() {
        return connection;
    }

    public String getDbPath() {
        return dbPath;
    }

    @Override
    public void close() {
        try {
            if (connection != null && !connection.isClosed()) {
                connection.commit();
                connection.close();
                logger.info("SQLite connection closed");
            }
        } catch (SQLException e) {
            logger.error("Error closing connection: {}", e.getMessage());
        }
    }

    // Utility method to get JDBC URL for Spark
    public static String getJdbcUrl(String dbPath) {
        return "jdbc:sqlite:" + dbPath;
    }
}
