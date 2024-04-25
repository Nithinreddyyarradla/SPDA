package com.spda;

import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;

public class ProcessorMain {

    private static final Logger logger = LoggerFactory.getLogger(ProcessorMain.class);

    // Configuration defaults
    private static final String DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String DEFAULT_TOPIC = "sensor-events";
    private static final String DEFAULT_DB_PATH = "data/sensors.db";
    private static final String DEFAULT_CHECKPOINT_DIR = "checkpoints";

    public static void main(String[] args) {
        ProcessorMain app = new ProcessorMain();
        app.run(args);
    }

    public void run(String[] args) {
        Config config = parseArgs(args);

        logger.info("=== Spark Processor ===");
        logger.info("Mode: {}", config.mode);
        logger.info("Bootstrap servers: {}", config.bootstrapServers);
        logger.info("Topic: {}", config.topic);
        logger.info("Database: {}", config.dbPath);

        // Ensure data directory exists
        new File(config.dbPath).getParentFile().mkdirs();
        new File(config.checkpointDir).mkdirs();

        // Create Spark session
        SparkSession spark = createSparkSession(config);

        try {
            switch (config.mode) {
                case "stream":
                    runStreamProcessor(spark, config);
                    break;
                case "batch":
                    runBatchProcessor(spark, config);
                    break;
                case "anomaly":
                    runAnomalyDetection(spark, config);
                    break;
                case "all":
                    // Run batch analytics first, then start streaming
                    runBatchProcessor(spark, config);
                    runAnomalyDetection(spark, config);
                    runStreamProcessor(spark, config);
                    break;
                default:
                    logger.error("Unknown mode: {}", config.mode);
                    printUsage();
                    System.exit(1);
            }
        } catch (Exception e) {
            logger.error("Fatal error: {}", e.getMessage(), e);
            System.exit(1);
        } finally {
            spark.stop();
        }
    }

    private SparkSession createSparkSession(Config config) {
        SparkSession.Builder builder = SparkSession.builder()
                .appName("SPDA-Processor")
                .config("spark.sql.streaming.checkpointLocation", config.checkpointDir)
                .config("spark.sql.shuffle.partitions", "4")
                .config("spark.driver.memory", "2g")
                .config("spark.executor.memory", "2g");

        if (config.master != null) {
            builder.master(config.master);
        } else {
            // Default to local mode for development
            builder.master("local[*]");
        }

        SparkSession spark = builder.getOrCreate();
        spark.sparkContext().setLogLevel("WARN");

        logger.info("Spark session created: {}", spark.version());
        return spark;
    }

    private void runStreamProcessor(SparkSession spark, Config config) throws Exception {
        logger.info("Starting Stream Processor...");

        StreamProcessor processor = StreamProcessor.builder(spark)
                .kafkaBootstrapServers(config.bootstrapServers)
                .kafkaTopic(config.topic)
                .dbPath(config.dbPath)
                .checkpointLocation(config.checkpointDir)
                .build();

        processor.startStreaming();
    }

    private void runBatchProcessor(SparkSession spark, Config config) {
        logger.info("Starting Batch Processor...");

        BatchProcessor processor = BatchProcessor.builder(spark)
                .dbPath(config.dbPath)
                .build();

        processor.runAllAnalytics();
    }

    private void runAnomalyDetection(SparkSession spark, Config config) {
        logger.info("Starting Anomaly Detection...");

        AnomalyDetector detector = AnomalyDetector.builder(spark)
                .dbPath(config.dbPath)
                .zScoreThreshold(config.zScoreThreshold)
                .rollingWindowSeconds(config.rollingWindowSeconds)
                .build();

        detector.runAnomalyDetection();
    }

    private Config parseArgs(String[] args) {
        Config config = new Config();

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--mode":
                case "-m":
                    config.mode = args[++i];
                    break;
                case "--bootstrap-servers":
                case "-b":
                    config.bootstrapServers = args[++i];
                    break;
                case "--topic":
                case "-t":
                    config.topic = args[++i];
                    break;
                case "--db":
                case "-d":
                    config.dbPath = args[++i];
                    break;
                case "--checkpoint":
                case "-c":
                    config.checkpointDir = args[++i];
                    break;
                case "--master":
                    config.master = args[++i];
                    break;
                case "--z-threshold":
                    config.zScoreThreshold = Double.parseDouble(args[++i]);
                    break;
                case "--window":
                    config.rollingWindowSeconds = Integer.parseInt(args[++i]);
                    break;
                case "--help":
                case "-h":
                    printUsage();
                    System.exit(0);
                    break;
                default:
                    logger.warn("Unknown argument: {}", args[i]);
            }
        }

        return config;
    }

    private void printUsage() {
        System.out.println("Spark Stream/Batch Processor");
        System.out.println();
        System.out.println("Usage: java -jar spark-processor.jar [options]");
        System.out.println();
        System.out.println("Options:");
        System.out.println("  -m, --mode             Processing mode: stream, batch, anomaly, all (default: stream)");
        System.out.println("  -b, --bootstrap-servers Kafka bootstrap servers (default: localhost:9092)");
        System.out.println("  -t, --topic            Kafka topic (default: sensor-events)");
        System.out.println("  -d, --db               SQLite database path (default: data/sensors.db)");
        System.out.println("  -c, --checkpoint       Checkpoint directory (default: checkpoints)");
        System.out.println("  --master               Spark master URL (default: local[*])");
        System.out.println("  --z-threshold          Z-score threshold for anomaly detection (default: 3.0)");
        System.out.println("  --window               Rolling window in seconds for stats (default: 300)");
        System.out.println("  -h, --help             Show this help");
        System.out.println();
        System.out.println("Modes:");
        System.out.println("  stream  - Run Spark Structured Streaming from Kafka");
        System.out.println("  batch   - Run batch analytics on existing data");
        System.out.println("  anomaly - Run anomaly detection on existing data");
        System.out.println("  all     - Run batch, anomaly detection, then start streaming");
    }

    private static class Config {
        String mode = "stream";
        String bootstrapServers = DEFAULT_BOOTSTRAP_SERVERS;
        String topic = DEFAULT_TOPIC;
        String dbPath = DEFAULT_DB_PATH;
        String checkpointDir = DEFAULT_CHECKPOINT_DIR;
        String master = null;
        double zScoreThreshold = 3.0;
        int rollingWindowSeconds = 300;
    }
}
