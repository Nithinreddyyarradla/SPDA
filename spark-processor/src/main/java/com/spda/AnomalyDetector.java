package com.spda;

import com.spda.utils.SQLiteWriter;
import org.apache.spark.sql.*;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Properties;

import static org.apache.spark.sql.functions.*;

public class AnomalyDetector {

    private static final Logger logger = LoggerFactory.getLogger(AnomalyDetector.class);

    private final SparkSession spark;
    private final String dbPath;
    private final String jdbcUrl;
    private final double zScoreThreshold;
    private final int rollingWindowSeconds;

    public AnomalyDetector(SparkSession spark, String dbPath, double zScoreThreshold, int rollingWindowSeconds) {
        this.spark = spark;
        this.dbPath = dbPath;
        this.jdbcUrl = "jdbc:sqlite:" + dbPath;
        this.zScoreThreshold = zScoreThreshold;
        this.rollingWindowSeconds = rollingWindowSeconds;
    }

    public Dataset<Row> loadRawReadings() {
        return spark.read()
                .format("jdbc")
                .option("url", jdbcUrl)
                .option("dbtable", "raw_readings")
                .option("driver", "org.sqlite.JDBC")
                .load()
                .withColumn("timestamp", to_timestamp(col("timestamp")));
    }

    public Dataset<Row> detectZScoreAnomalies(Dataset<Row> readings) {
        logger.info("Detecting anomalies using z-score (threshold: {}, window: {}s)...",
                zScoreThreshold, rollingWindowSeconds);

        // Define rolling window for computing stats
        WindowSpec rollingWindow = Window
                .partitionBy("sensor_id")
                .orderBy(col("timestamp").cast("long"))
                .rangeBetween(-rollingWindowSeconds, 0);

        Dataset<Row> withStats = readings
                .filter(col("value").isNotNull())
                .withColumn("rolling_mean", avg("value").over(rollingWindow))
                .withColumn("rolling_std", stddev("value").over(rollingWindow))
                .withColumn("rolling_count", count("value").over(rollingWindow));

        // Calculate z-score and detect anomalies
        Dataset<Row> withZScore = withStats
                .withColumn("z_score",
                        when(col("rolling_std").gt(0),
                                abs(col("value").minus(col("rolling_mean"))).divide(col("rolling_std")))
                                .otherwise(lit(0)))
                .withColumn("deviation", col("value").minus(col("rolling_mean")));

        // Filter anomalies
        Dataset<Row> anomalies = withZScore
                .filter(col("z_score").geq(zScoreThreshold))
                .filter(col("rolling_count").geq(5))  // Need enough data points
                .withColumn("anomaly_type",
                        when(col("value").gt(col("rolling_mean")), lit("HIGH"))
                                .otherwise(lit("LOW")))
                .withColumn("severity",
                        when(col("z_score").geq(5), lit("CRITICAL"))
                                .when(col("z_score").geq(4), lit("HIGH"))
                                .when(col("z_score").geq(3), lit("MEDIUM"))
                                .otherwise(lit("LOW")))
                .select(
                        col("sensor_id"),
                        col("sensor_type"),
                        col("timestamp"),
                        col("value"),
                        col("rolling_mean").as("expected_value"),
                        col("deviation"),
                        col("z_score"),
                        col("anomaly_type"),
                        col("severity")
                );

        return anomalies;
    }

    public Dataset<Row> detectSpikeAnomalies(Dataset<Row> readings) {
        logger.info("Detecting spike anomalies...");

        WindowSpec lagWindow = Window
                .partitionBy("sensor_id")
                .orderBy("timestamp");

        return readings
                .filter(col("value").isNotNull())
                .withColumn("prev_value", lag("value", 1).over(lagWindow))
                .withColumn("next_value", lead("value", 1).over(lagWindow))
                .withColumn("change_from_prev", abs(col("value").minus(col("prev_value"))))
                .withColumn("change_to_next", abs(col("next_value").minus(col("value"))))
                .filter(col("prev_value").isNotNull().and(col("next_value").isNotNull()))
                // Spike: big change from prev AND big change to next (returns to normal)
                .withColumn("avg_neighbor", col("prev_value").plus(col("next_value")).divide(2))
                .withColumn("spike_magnitude", abs(col("value").minus(col("avg_neighbor"))))
                .withColumn("is_spike",
                        col("spike_magnitude").gt(
                                abs(col("next_value").minus(col("prev_value"))).multiply(2)))
                .filter(col("is_spike"))
                .withColumn("anomaly_type", lit("SPIKE"))
                .withColumn("severity",
                        when(col("spike_magnitude").gt(col("avg_neighbor").multiply(0.5)), lit("HIGH"))
                                .otherwise(lit("MEDIUM")))
                .select(
                        col("sensor_id"),
                        col("sensor_type"),
                        col("timestamp"),
                        col("value"),
                        col("avg_neighbor").as("expected_value"),
                        col("spike_magnitude").as("deviation"),
                        lit(0.0).as("z_score"),
                        col("anomaly_type"),
                        col("severity")
                );
    }

    public Dataset<Row> detectFlatlineAnomalies(Dataset<Row> readings, int minFlatlineCount) {
        logger.info("Detecting flatline anomalies (min count: {})...", minFlatlineCount);

        WindowSpec lagWindow = Window
                .partitionBy("sensor_id")
                .orderBy("timestamp");

        // Count consecutive identical values
        Dataset<Row> withPrev = readings
                .filter(col("value").isNotNull())
                .withColumn("prev_value", lag("value", 1).over(lagWindow))
                .withColumn("is_same", col("value").equalTo(col("prev_value")));

        // Group consecutive same values
        WindowSpec runningSum = Window
                .partitionBy("sensor_id")
                .orderBy("timestamp")
                .rowsBetween(Window.unboundedPreceding(), Window.currentRow());

        Dataset<Row> withGroups = withPrev
                .withColumn("group_change",
                        when(col("is_same").equalTo(false).or(col("prev_value").isNull()), lit(1))
                                .otherwise(lit(0)))
                .withColumn("group_id", sum("group_change").over(runningSum));

        // Count group sizes and find flatlines
        Dataset<Row> flatlines = withGroups
                .groupBy("sensor_id", "sensor_type", "group_id", "value")
                .agg(
                        min("timestamp").as("start_time"),
                        max("timestamp").as("end_time"),
                        count("*").as("flatline_count")
                )
                .filter(col("flatline_count").geq(minFlatlineCount))
                .withColumn("anomaly_type", lit("FLATLINE"))
                .withColumn("severity",
                        when(col("flatline_count").geq(minFlatlineCount * 3), lit("HIGH"))
                                .when(col("flatline_count").geq(minFlatlineCount * 2), lit("MEDIUM"))
                                .otherwise(lit("LOW")))
                .select(
                        col("sensor_id"),
                        col("sensor_type"),
                        col("start_time").as("timestamp"),
                        col("value"),
                        col("value").as("expected_value"),
                        lit(0.0).as("deviation"),
                        col("flatline_count").cast("double").as("z_score"),
                        col("anomaly_type"),
                        col("severity")
                );

        return flatlines;
    }

    public Dataset<Row> detectAllAnomalies(Dataset<Row> readings) {
        logger.info("Running comprehensive anomaly detection...");

        Dataset<Row> zScoreAnomalies = detectZScoreAnomalies(readings);
        Dataset<Row> spikeAnomalies = detectSpikeAnomalies(readings);
        Dataset<Row> flatlineAnomalies = detectFlatlineAnomalies(readings, 10);

        // Union all anomaly types
        return zScoreAnomalies
                .union(spikeAnomalies)
                .union(flatlineAnomalies)
                .orderBy("timestamp");
    }

    public void saveAnomaliesToDatabase(Dataset<Row> anomalies) {
        logger.info("Saving {} anomalies to database...", anomalies.count());

        try (SQLiteWriter writer = new SQLiteWriter(dbPath)) {
            anomalies.collectAsList().forEach(row -> {
                try {
                    writer.insertAnomaly(
                            row.getString(row.fieldIndex("sensor_id")),
                            row.getString(row.fieldIndex("sensor_type")),
                            row.getTimestamp(row.fieldIndex("timestamp")).toInstant(),
                            row.getDouble(row.fieldIndex("value")),
                            row.getDouble(row.fieldIndex("expected_value")),
                            row.getDouble(row.fieldIndex("deviation")),
                            row.getDouble(row.fieldIndex("z_score")),
                            row.getString(row.fieldIndex("anomaly_type")),
                            row.getString(row.fieldIndex("severity"))
                    );
                } catch (Exception e) {
                    logger.error("Error inserting anomaly: {}", e.getMessage());
                }
            });
            writer.commit();
            logger.info("Anomalies saved successfully");
        } catch (Exception e) {
            logger.error("Error saving anomalies: {}", e.getMessage());
        }
    }

    public void runAnomalyDetection() {
        logger.info("=== Running Anomaly Detection ===");

        Dataset<Row> readings = loadRawReadings().cache();
        long totalReadings = readings.count();
        logger.info("Loaded {} raw readings", totalReadings);

        if (totalReadings == 0) {
            logger.warn("No data to analyze");
            return;
        }

        // Run detection
        Dataset<Row> anomalies = detectAllAnomalies(readings).cache();
        long anomalyCount = anomalies.count();

        logger.info("Detected {} total anomalies", anomalyCount);

        if (anomalyCount > 0) {
            // Summary by type
            logger.info("Anomalies by Type:");
            anomalies.groupBy("anomaly_type")
                    .agg(count("*").as("count"))
                    .show();

            // Summary by severity
            logger.info("Anomalies by Severity:");
            anomalies.groupBy("severity")
                    .agg(count("*").as("count"))
                    .show();

            // Summary by sensor
            logger.info("Anomalies by Sensor (top 20):");
            anomalies.groupBy("sensor_id", "sensor_type")
                    .agg(count("*").as("anomaly_count"))
                    .orderBy(desc("anomaly_count"))
                    .show(20);

            // Show sample anomalies
            logger.info("Sample Anomalies:");
            anomalies.show(20, false);

            // Save to database
            saveAnomaliesToDatabase(anomalies);
        }

        readings.unpersist();
        anomalies.unpersist();
        logger.info("=== Anomaly Detection Complete ===");
    }

    // Real-time anomaly detection for streaming
    public Dataset<Row> detectStreamingAnomalies(Dataset<Row> streamingReadings,
                                                   Dataset<Row> historicalStats) {
        // Join with pre-computed historical statistics
        return streamingReadings
                .join(historicalStats,
                        streamingReadings.col("sensor_id").equalTo(historicalStats.col("sensor_id")),
                        "left")
                .withColumn("z_score",
                        when(historicalStats.col("stddev").gt(0),
                                abs(streamingReadings.col("value").minus(historicalStats.col("mean")))
                                        .divide(historicalStats.col("stddev")))
                                .otherwise(lit(0)))
                .filter(col("z_score").geq(zScoreThreshold))
                .select(
                        streamingReadings.col("sensor_id"),
                        streamingReadings.col("sensor_type"),
                        streamingReadings.col("timestamp"),
                        streamingReadings.col("value"),
                        historicalStats.col("mean").as("expected_value"),
                        streamingReadings.col("value").minus(historicalStats.col("mean")).as("deviation"),
                        col("z_score"),
                        when(streamingReadings.col("value").gt(historicalStats.col("mean")), lit("HIGH"))
                                .otherwise(lit("LOW")).as("anomaly_type"),
                        when(col("z_score").geq(5), lit("CRITICAL"))
                                .when(col("z_score").geq(4), lit("HIGH"))
                                .otherwise(lit("MEDIUM")).as("severity")
                );
    }

    // Builder pattern
    public static Builder builder(SparkSession spark) {
        return new Builder(spark);
    }

    public static class Builder {
        private final SparkSession spark;
        private String dbPath = "data/sensors.db";
        private double zScoreThreshold = 3.0;
        private int rollingWindowSeconds = 300;

        public Builder(SparkSession spark) {
            this.spark = spark;
        }

        public Builder dbPath(String path) {
            this.dbPath = path;
            return this;
        }

        public Builder zScoreThreshold(double threshold) {
            this.zScoreThreshold = threshold;
            return this;
        }

        public Builder rollingWindowSeconds(int seconds) {
            this.rollingWindowSeconds = seconds;
            return this;
        }

        public AnomalyDetector build() {
            return new AnomalyDetector(spark, dbPath, zScoreThreshold, rollingWindowSeconds);
        }
    }
}
