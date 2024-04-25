package com.spda;

import com.spda.utils.SQLiteWriter;
import org.apache.spark.sql.*;
import org.apache.spark.sql.streaming.*;
import org.apache.spark.sql.types.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeoutException;

import static org.apache.spark.sql.functions.*;

public class StreamProcessor {

    private static final Logger logger = LoggerFactory.getLogger(StreamProcessor.class);

    private final SparkSession spark;
    private final String kafkaBootstrapServers;
    private final String kafkaTopic;
    private final String dbPath;
    private final String checkpointLocation;

    // Schema for sensor readings
    private static final StructType SENSOR_SCHEMA = new StructType()
            .add("sensor_id", DataTypes.StringType)
            .add("sensor_type", DataTypes.StringType)
            .add("timestamp", DataTypes.TimestampType)
            .add("value", DataTypes.DoubleType)
            .add("values", DataTypes.createMapType(DataTypes.StringType, DataTypes.DoubleType))
            .add("location", new StructType()
                    .add("latitude", DataTypes.DoubleType)
                    .add("longitude", DataTypes.DoubleType)
                    .add("altitude", DataTypes.DoubleType))
            .add("unit", DataTypes.StringType)
            .add("quality", DataTypes.DoubleType);

    public StreamProcessor(SparkSession spark, String kafkaBootstrapServers,
                           String kafkaTopic, String dbPath, String checkpointLocation) {
        this.spark = spark;
        this.kafkaBootstrapServers = kafkaBootstrapServers;
        this.kafkaTopic = kafkaTopic;
        this.dbPath = dbPath;
        this.checkpointLocation = checkpointLocation;
    }

    public void startStreaming() throws TimeoutException, StreamingQueryException {
        logger.info("Starting stream processor...");
        logger.info("Kafka: {} / Topic: {}", kafkaBootstrapServers, kafkaTopic);
        logger.info("Database: {}", dbPath);

        // Read from Kafka
        Dataset<Row> kafkaStream = spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", kafkaBootstrapServers)
                .option("subscribe", kafkaTopic)
                .option("startingOffsets", "latest")
                .option("failOnDataLoss", "false")
                .load();

        // Parse JSON and extract fields
        Dataset<Row> sensorStream = kafkaStream
                .selectExpr("CAST(key AS STRING) as sensor_key",
                        "CAST(value AS STRING) as json_value",
                        "timestamp as kafka_timestamp")
                .select(
                        col("sensor_key"),
                        from_json(col("json_value"), SENSOR_SCHEMA).as("data"),
                        col("kafka_timestamp")
                )
                .select(
                        col("data.sensor_id").as("sensor_id"),
                        col("data.sensor_type").as("sensor_type"),
                        col("data.timestamp").as("event_time"),
                        col("data.value").as("value"),
                        col("data.values").as("values"),
                        col("data.location.latitude").as("latitude"),
                        col("data.location.longitude").as("longitude"),
                        col("data.location.altitude").as("altitude"),
                        col("data.unit").as("unit"),
                        col("data.quality").as("quality"),
                        col("kafka_timestamp")
                )
                .withWatermark("event_time", "10 seconds");

        // Start multiple streaming queries

        // 1. Raw readings sink (write to SQLite)
        StreamingQuery rawQuery = startRawReadingsSink(sensorStream);

        // 2. Tumbling window aggregations (1 minute)
        StreamingQuery tumblingQuery = startTumblingWindowAggregation(sensorStream);

        // 3. Sliding window aggregations (5 min window, 1 min slide)
        StreamingQuery slidingQuery = startSlidingWindowAggregation(sensorStream);

        // 4. Sensor health monitoring
        StreamingQuery healthQuery = startHealthMonitoring(sensorStream);

        logger.info("All streaming queries started");

        // Wait for any query to terminate
        spark.streams().awaitAnyTermination();
    }

    private StreamingQuery startRawReadingsSink(Dataset<Row> stream) throws TimeoutException {
        return stream
                .writeStream()
                .outputMode("append")
                .foreachBatch((batchDF, batchId) -> {
                    if (batchDF.count() > 0) {
                        writeRawReadings(batchDF, batchId);
                    }
                })
                .option("checkpointLocation", checkpointLocation + "/raw")
                .queryName("raw_readings_sink")
                .start();
    }

    private StreamingQuery startTumblingWindowAggregation(Dataset<Row> stream) throws TimeoutException {
        Dataset<Row> windowedAgg = stream
                .filter(col("value").isNotNull())
                .groupBy(
                        col("sensor_id"),
                        col("sensor_type"),
                        window(col("event_time"), "1 minute")
                )
                .agg(
                        count("*").as("count"),
                        min("value").as("min_value"),
                        max("value").as("max_value"),
                        avg("value").as("avg_value"),
                        sum("value").as("sum_value"),
                        stddev("value").as("stddev_value")
                )
                .select(
                        col("sensor_id"),
                        col("sensor_type"),
                        col("window.start").as("window_start"),
                        col("window.end").as("window_end"),
                        lit("tumbling_1min").as("window_type"),
                        col("count"),
                        col("min_value"),
                        col("max_value"),
                        col("avg_value"),
                        col("sum_value"),
                        col("stddev_value")
                );

        return windowedAgg
                .writeStream()
                .outputMode("update")
                .foreachBatch((batchDF, batchId) -> {
                    if (batchDF.count() > 0) {
                        writeWindowedMetrics(batchDF, batchId);
                    }
                })
                .option("checkpointLocation", checkpointLocation + "/tumbling")
                .queryName("tumbling_window_metrics")
                .start();
    }

    private StreamingQuery startSlidingWindowAggregation(Dataset<Row> stream) throws TimeoutException {
        Dataset<Row> windowedAgg = stream
                .filter(col("value").isNotNull())
                .groupBy(
                        col("sensor_id"),
                        col("sensor_type"),
                        window(col("event_time"), "5 minutes", "1 minute")
                )
                .agg(
                        count("*").as("count"),
                        min("value").as("min_value"),
                        max("value").as("max_value"),
                        avg("value").as("avg_value"),
                        sum("value").as("sum_value"),
                        stddev("value").as("stddev_value")
                )
                .select(
                        col("sensor_id"),
                        col("sensor_type"),
                        col("window.start").as("window_start"),
                        col("window.end").as("window_end"),
                        lit("sliding_5min").as("window_type"),
                        col("count"),
                        col("min_value"),
                        col("max_value"),
                        col("avg_value"),
                        col("sum_value"),
                        col("stddev_value")
                );

        return windowedAgg
                .writeStream()
                .outputMode("update")
                .foreachBatch((batchDF, batchId) -> {
                    if (batchDF.count() > 0) {
                        writeWindowedMetrics(batchDF, batchId);
                    }
                })
                .option("checkpointLocation", checkpointLocation + "/sliding")
                .queryName("sliding_window_metrics")
                .start();
    }

    private StreamingQuery startHealthMonitoring(Dataset<Row> stream) throws TimeoutException {
        Dataset<Row> healthAgg = stream
                .groupBy(
                        col("sensor_id"),
                        col("sensor_type"),
                        window(col("event_time"), "1 minute")
                )
                .agg(
                        max("event_time").as("last_seen"),
                        count("*").as("reading_count"),
                        avg("quality").as("avg_quality")
                )
                .select(
                        col("sensor_id"),
                        col("sensor_type"),
                        col("last_seen"),
                        col("reading_count"),
                        col("avg_quality")
                );

        return healthAgg
                .writeStream()
                .outputMode("update")
                .foreachBatch((batchDF, batchId) -> {
                    if (batchDF.count() > 0) {
                        updateSensorHealth(batchDF, batchId);
                    }
                })
                .option("checkpointLocation", checkpointLocation + "/health")
                .queryName("sensor_health_monitor")
                .start();
    }

    private void writeRawReadings(Dataset<Row> batchDF, long batchId) {
        logger.debug("Writing batch {} with {} raw readings", batchId, batchDF.count());

        try (SQLiteWriter writer = new SQLiteWriter(dbPath)) {
            batchDF.collectAsList().forEach(row -> {
                try {
                    String valuesJson = row.isNullAt(row.fieldIndex("values")) ? null :
                            row.getMap(row.fieldIndex("values")).toString();

                    writer.insertRawReading(
                            row.getString(row.fieldIndex("sensor_id")),
                            row.getString(row.fieldIndex("sensor_type")),
                            row.getTimestamp(row.fieldIndex("event_time")).toInstant(),
                            row.isNullAt(row.fieldIndex("value")) ? null : row.getDouble(row.fieldIndex("value")),
                            valuesJson,
                            row.isNullAt(row.fieldIndex("latitude")) ? null : row.getDouble(row.fieldIndex("latitude")),
                            row.isNullAt(row.fieldIndex("longitude")) ? null : row.getDouble(row.fieldIndex("longitude")),
                            row.isNullAt(row.fieldIndex("altitude")) ? null : row.getDouble(row.fieldIndex("altitude")),
                            row.getString(row.fieldIndex("unit")),
                            row.isNullAt(row.fieldIndex("quality")) ? null : row.getDouble(row.fieldIndex("quality"))
                    );
                } catch (Exception e) {
                    logger.error("Error inserting raw reading: {}", e.getMessage());
                }
            });
            writer.commit();
        } catch (Exception e) {
            logger.error("Error writing raw readings batch {}: {}", batchId, e.getMessage());
        }
    }

    private void writeWindowedMetrics(Dataset<Row> batchDF, long batchId) {
        logger.debug("Writing batch {} with {} windowed metrics", batchId, batchDF.count());

        try (SQLiteWriter writer = new SQLiteWriter(dbPath)) {
            batchDF.collectAsList().forEach(row -> {
                try {
                    writer.insertWindowedMetric(
                            row.getString(row.fieldIndex("sensor_id")),
                            row.getString(row.fieldIndex("sensor_type")),
                            row.getTimestamp(row.fieldIndex("window_start")).toInstant(),
                            row.getTimestamp(row.fieldIndex("window_end")).toInstant(),
                            row.getString(row.fieldIndex("window_type")),
                            row.getLong(row.fieldIndex("count")),
                            row.isNullAt(row.fieldIndex("min_value")) ? 0 : row.getDouble(row.fieldIndex("min_value")),
                            row.isNullAt(row.fieldIndex("max_value")) ? 0 : row.getDouble(row.fieldIndex("max_value")),
                            row.isNullAt(row.fieldIndex("avg_value")) ? 0 : row.getDouble(row.fieldIndex("avg_value")),
                            row.isNullAt(row.fieldIndex("sum_value")) ? 0 : row.getDouble(row.fieldIndex("sum_value")),
                            row.isNullAt(row.fieldIndex("stddev_value")) ? 0 : row.getDouble(row.fieldIndex("stddev_value"))
                    );
                } catch (Exception e) {
                    logger.error("Error inserting windowed metric: {}", e.getMessage());
                }
            });
            writer.commit();
        } catch (Exception e) {
            logger.error("Error writing windowed metrics batch {}: {}", batchId, e.getMessage());
        }
    }

    private void updateSensorHealth(Dataset<Row> batchDF, long batchId) {
        logger.debug("Updating sensor health for batch {}", batchId);

        try (SQLiteWriter writer = new SQLiteWriter(dbPath)) {
            batchDF.collectAsList().forEach(row -> {
                try {
                    writer.updateSensorHealth(
                            row.getString(row.fieldIndex("sensor_id")),
                            row.getString(row.fieldIndex("sensor_type")),
                            row.getTimestamp(row.fieldIndex("last_seen")).toInstant(),
                            row.getLong(row.fieldIndex("reading_count")),
                            0,
                            row.isNullAt(row.fieldIndex("avg_quality")) ? 1.0 : row.getDouble(row.fieldIndex("avg_quality")),
                            "active"
                    );
                } catch (Exception e) {
                    logger.error("Error updating sensor health: {}", e.getMessage());
                }
            });
            writer.commit();
        } catch (Exception e) {
            logger.error("Error updating sensor health batch {}: {}", batchId, e.getMessage());
        }
    }

    // Builder pattern
    public static Builder builder(SparkSession spark) {
        return new Builder(spark);
    }

    public static class Builder {
        private final SparkSession spark;
        private String kafkaBootstrapServers = "localhost:9092";
        private String kafkaTopic = "sensor-events";
        private String dbPath = "data/sensors.db";
        private String checkpointLocation = "checkpoints";

        public Builder(SparkSession spark) {
            this.spark = spark;
        }

        public Builder kafkaBootstrapServers(String servers) {
            this.kafkaBootstrapServers = servers;
            return this;
        }

        public Builder kafkaTopic(String topic) {
            this.kafkaTopic = topic;
            return this;
        }

        public Builder dbPath(String path) {
            this.dbPath = path;
            return this;
        }

        public Builder checkpointLocation(String location) {
            this.checkpointLocation = location;
            return this;
        }

        public StreamProcessor build() {
            return new StreamProcessor(spark, kafkaBootstrapServers, kafkaTopic, dbPath, checkpointLocation);
        }
    }
}
