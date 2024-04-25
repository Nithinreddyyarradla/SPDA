package com.spda;

import org.apache.spark.sql.*;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

import static org.apache.spark.sql.functions.*;

public class BatchProcessor {

    private static final Logger logger = LoggerFactory.getLogger(BatchProcessor.class);

    private final SparkSession spark;
    private final String dbPath;
    private final String jdbcUrl;

    public BatchProcessor(SparkSession spark, String dbPath) {
        this.spark = spark;
        this.dbPath = dbPath;
        this.jdbcUrl = "jdbc:sqlite:" + dbPath;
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

    public Dataset<Row> loadWindowedMetrics() {
        return spark.read()
                .format("jdbc")
                .option("url", jdbcUrl)
                .option("dbtable", "windowed_metrics")
                .option("driver", "org.sqlite.JDBC")
                .load()
                .withColumn("window_start", to_timestamp(col("window_start")))
                .withColumn("window_end", to_timestamp(col("window_end")));
    }

    public Dataset<Row> computeMovingAverages(Dataset<Row> readings) {
        logger.info("Computing moving averages...");

        // Define windows for different time ranges
        WindowSpec window5min = Window
                .partitionBy("sensor_id")
                .orderBy(col("timestamp").cast("long"))
                .rangeBetween(-300, 0);

        WindowSpec window15min = Window
                .partitionBy("sensor_id")
                .orderBy(col("timestamp").cast("long"))
                .rangeBetween(-900, 0);

        WindowSpec window1hour = Window
                .partitionBy("sensor_id")
                .orderBy(col("timestamp").cast("long"))
                .rangeBetween(-3600, 0);

        return readings
                .filter(col("value").isNotNull())
                .withColumn("ma_5min", avg("value").over(window5min))
                .withColumn("ma_15min", avg("value").over(window15min))
                .withColumn("ma_1hour", avg("value").over(window1hour))
                .withColumn("std_5min", stddev("value").over(window5min))
                .withColumn("std_15min", stddev("value").over(window15min))
                .withColumn("count_5min", count("value").over(window5min))
                .select(
                        col("sensor_id"),
                        col("sensor_type"),
                        col("timestamp"),
                        col("value"),
                        col("ma_5min"),
                        col("ma_15min"),
                        col("ma_1hour"),
                        col("std_5min"),
                        col("std_15min"),
                        col("count_5min")
                );
    }

    public Dataset<Row> computeRateOfChange(Dataset<Row> readings) {
        logger.info("Computing rate of change...");

        WindowSpec lagWindow = Window
                .partitionBy("sensor_id")
                .orderBy("timestamp");

        return readings
                .filter(col("value").isNotNull())
                .withColumn("prev_value", lag("value", 1).over(lagWindow))
                .withColumn("prev_timestamp", lag("timestamp", 1).over(lagWindow))
                .withColumn("value_change", col("value").minus(col("prev_value")))
                .withColumn("time_delta_sec",
                        col("timestamp").cast("long").minus(col("prev_timestamp").cast("long")))
                .withColumn("rate_of_change",
                        when(col("time_delta_sec").gt(0),
                                col("value_change").divide(col("time_delta_sec")))
                                .otherwise(lit(0)))
                .filter(col("prev_value").isNotNull())
                .select(
                        col("sensor_id"),
                        col("sensor_type"),
                        col("timestamp"),
                        col("value"),
                        col("prev_value"),
                        col("value_change"),
                        col("time_delta_sec"),
                        col("rate_of_change")
                );
    }

    public Dataset<Row> detectThresholdBreaches(Dataset<Row> readings) {
        logger.info("Detecting threshold breaches...");

        // Define thresholds by sensor type
        return readings
                .filter(col("value").isNotNull())
                .withColumn("threshold_low",
                        when(col("sensor_type").equalTo("TEMPERATURE"), lit(-10.0))
                                .when(col("sensor_type").equalTo("HUMIDITY"), lit(10.0))
                                .when(col("sensor_type").equalTo("PRESSURE"), lit(980.0))
                                .otherwise(lit(Double.MIN_VALUE)))
                .withColumn("threshold_high",
                        when(col("sensor_type").equalTo("TEMPERATURE"), lit(40.0))
                                .when(col("sensor_type").equalTo("HUMIDITY"), lit(90.0))
                                .when(col("sensor_type").equalTo("PRESSURE"), lit(1040.0))
                                .otherwise(lit(Double.MAX_VALUE)))
                .withColumn("breach_type",
                        when(col("value").lt(col("threshold_low")), lit("LOW"))
                                .when(col("value").gt(col("threshold_high")), lit("HIGH"))
                                .otherwise(lit(null)))
                .filter(col("breach_type").isNotNull())
                .select(
                        col("sensor_id"),
                        col("sensor_type"),
                        col("timestamp"),
                        col("value"),
                        col("threshold_low"),
                        col("threshold_high"),
                        col("breach_type")
                );
    }

    public Dataset<Row> computeHourlyAggregates(Dataset<Row> readings) {
        logger.info("Computing hourly aggregates...");

        return readings
                .filter(col("value").isNotNull())
                .withColumn("hour", date_trunc("hour", col("timestamp")))
                .groupBy(
                        col("sensor_id"),
                        col("sensor_type"),
                        col("hour")
                )
                .agg(
                        count("*").as("count"),
                        min("value").as("min_value"),
                        max("value").as("max_value"),
                        avg("value").as("avg_value"),
                        sum("value").as("sum_value"),
                        stddev("value").as("stddev_value"),
                        avg("quality").as("avg_quality"),
                        first("unit").as("unit")
                )
                .orderBy("sensor_id", "hour");
    }

    public Dataset<Row> computeDailyAggregates(Dataset<Row> readings) {
        logger.info("Computing daily aggregates...");

        return readings
                .filter(col("value").isNotNull())
                .withColumn("day", to_date(col("timestamp")))
                .groupBy(
                        col("sensor_id"),
                        col("sensor_type"),
                        col("day")
                )
                .agg(
                        count("*").as("count"),
                        min("value").as("min_value"),
                        max("value").as("max_value"),
                        avg("value").as("avg_value"),
                        sum("value").as("sum_value"),
                        stddev("value").as("stddev_value"),
                        avg("quality").as("avg_quality")
                )
                .orderBy("sensor_id", "day");
    }

    public Dataset<Row> findMissingSensorData(Dataset<Row> readings, int expectedIntervalSeconds) {
        logger.info("Finding missing sensor data (expected interval: {}s)...", expectedIntervalSeconds);

        WindowSpec lagWindow = Window
                .partitionBy("sensor_id")
                .orderBy("timestamp");

        return readings
                .withColumn("prev_timestamp", lag("timestamp", 1).over(lagWindow))
                .withColumn("gap_seconds",
                        col("timestamp").cast("long").minus(col("prev_timestamp").cast("long")))
                .filter(col("gap_seconds").gt(expectedIntervalSeconds * 2))
                .select(
                        col("sensor_id"),
                        col("sensor_type"),
                        col("prev_timestamp").as("gap_start"),
                        col("timestamp").as("gap_end"),
                        col("gap_seconds"),
                        (col("gap_seconds").divide(expectedIntervalSeconds)).minus(1).cast("int").as("missing_readings")
                )
                .orderBy("sensor_id", "gap_start");
    }

    public Dataset<Row> computeSensorSummary(Dataset<Row> readings) {
        logger.info("Computing sensor summary statistics...");

        return readings
                .filter(col("value").isNotNull())
                .groupBy("sensor_id", "sensor_type")
                .agg(
                        count("*").as("total_readings"),
                        min("timestamp").as("first_reading"),
                        max("timestamp").as("last_reading"),
                        min("value").as("min_value"),
                        max("value").as("max_value"),
                        avg("value").as("avg_value"),
                        stddev("value").as("stddev_value"),
                        avg("quality").as("avg_quality"),
                        first("unit").as("unit")
                )
                .withColumn("value_range", col("max_value").minus(col("min_value")))
                .orderBy("sensor_type", "sensor_id");
    }

    public void saveToDatabase(Dataset<Row> df, String tableName) {
        logger.info("Saving {} rows to table: {}", df.count(), tableName);

        Properties props = new Properties();
        props.setProperty("driver", "org.sqlite.JDBC");

        df.write()
                .mode(SaveMode.Append)
                .jdbc(jdbcUrl, tableName, props);
    }

    public void runAllAnalytics() {
        logger.info("=== Running Batch Analytics ===");

        Dataset<Row> readings = loadRawReadings().cache();
        long totalReadings = readings.count();
        logger.info("Loaded {} raw readings", totalReadings);

        if (totalReadings == 0) {
            logger.warn("No data to process");
            return;
        }

        // Compute and display summary
        Dataset<Row> summary = computeSensorSummary(readings);
        logger.info("Sensor Summary:");
        summary.show(50, false);

        // Compute moving averages
        Dataset<Row> movingAvgs = computeMovingAverages(readings);
        logger.info("Moving Averages Sample:");
        movingAvgs.show(10, false);

        // Compute rate of change
        Dataset<Row> rateOfChange = computeRateOfChange(readings);
        logger.info("Rate of Change Sample:");
        rateOfChange.show(10, false);

        // Detect threshold breaches
        Dataset<Row> breaches = detectThresholdBreaches(readings);
        long breachCount = breaches.count();
        logger.info("Threshold Breaches: {} detected", breachCount);
        if (breachCount > 0) {
            breaches.show(20, false);
        }

        // Hourly aggregates
        Dataset<Row> hourly = computeHourlyAggregates(readings);
        logger.info("Hourly Aggregates:");
        hourly.show(20, false);

        // Find missing data
        Dataset<Row> gaps = findMissingSensorData(readings, 1);
        long gapCount = gaps.count();
        logger.info("Data Gaps: {} detected", gapCount);
        if (gapCount > 0) {
            gaps.show(20, false);
        }

        readings.unpersist();
        logger.info("=== Batch Analytics Complete ===");
    }

    // Builder pattern
    public static Builder builder(SparkSession spark) {
        return new Builder(spark);
    }

    public static class Builder {
        private final SparkSession spark;
        private String dbPath = "data/sensors.db";

        public Builder(SparkSession spark) {
            this.spark = spark;
        }

        public Builder dbPath(String path) {
            this.dbPath = path;
            return this;
        }

        public BatchProcessor build() {
            return new BatchProcessor(spark, dbPath);
        }
    }
}
