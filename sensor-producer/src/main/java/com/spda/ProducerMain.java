package com.spda;

import com.spda.models.SensorReading;
import com.spda.models.SensorReading.SensorType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

public class ProducerMain {

    private static final Logger logger = LoggerFactory.getLogger(ProducerMain.class);

    // Configuration defaults
    private static final String DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String DEFAULT_TOPIC = "sensor-events";
    private static final int DEFAULT_SENSORS_PER_TYPE = 5;
    private static final int DEFAULT_INTERVAL_MS = 100;
    private static final int DEFAULT_DURATION_SECONDS = 60;

    private final AtomicBoolean running = new AtomicBoolean(true);

    public static void main(String[] args) {
        ProducerMain app = new ProducerMain();
        app.run(args);
    }

    public void run(String[] args) {
        // Parse command line arguments
        Config config = parseArgs(args);

        logger.info("=== Sensor Data Producer ===");
        logger.info("Bootstrap servers: {}", config.bootstrapServers);
        logger.info("Topic: {}", config.topic);
        logger.info("Sensors per type: {}", config.sensorsPerType);
        logger.info("Interval: {} ms", config.intervalMs);
        logger.info("Duration: {} seconds", config.durationSeconds);

        // Setup shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutdown signal received...");
            running.set(false);
        }));

        // Create sensor fleet
        List<SensorSimulator> sensors = createSensors(config);
        logger.info("Created {} sensors", sensors.size());

        // Create Kafka producer
        try (KafkaProducerService producer = KafkaProducerService.builder()
                .bootstrapServers(config.bootstrapServers)
                .topic(config.topic)
                .build()) {

            // Schedule sensor readings
            ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(
                    Math.min(sensors.size(), Runtime.getRuntime().availableProcessors()));

            long startTime = System.currentTimeMillis();
            long endTime = startTime + (config.durationSeconds * 1000L);

            // Start producing
            logger.info("Starting sensor data production...");

            List<ScheduledFuture<?>> futures = new ArrayList<>();
            for (SensorSimulator sensor : sensors) {
                // Stagger start times slightly to avoid burst
                int initialDelay = ThreadLocalRandom.current().nextInt(config.intervalMs);

                ScheduledFuture<?> future = scheduler.scheduleAtFixedRate(
                        () -> produceReading(producer, sensor),
                        initialDelay,
                        config.intervalMs,
                        TimeUnit.MILLISECONDS
                );
                futures.add(future);
            }

            // Wait for duration or shutdown
            while (running.get() && System.currentTimeMillis() < endTime) {
                try {
                    Thread.sleep(1000);
                    printProgress(producer, startTime);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }

            // Shutdown
            logger.info("Stopping producers...");
            for (ScheduledFuture<?> future : futures) {
                future.cancel(false);
            }
            scheduler.shutdown();

            try {
                if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                    scheduler.shutdownNow();
                }
            } catch (InterruptedException e) {
                scheduler.shutdownNow();
            }

            // Final flush
            producer.flush();
            producer.printStats();

            logger.info("=== Production Complete ===");
            logger.info("Total messages sent: {}", producer.getMessageCount());
            logger.info("Total errors: {}", producer.getErrorCount());

        } catch (Exception e) {
            logger.error("Fatal error: {}", e.getMessage(), e);
            System.exit(1);
        }
    }

    private void produceReading(KafkaProducerService producer, SensorSimulator sensor) {
        if (!running.get()) return;

        try {
            SensorReading reading = sensor.generateReading();
            producer.sendAsync(reading);
        } catch (Exception e) {
            logger.error("Error producing reading for {}: {}", sensor.getSensorId(), e.getMessage());
        }
    }

    private void printProgress(KafkaProducerService producer, long startTime) {
        long elapsed = (System.currentTimeMillis() - startTime) / 1000;
        long rate = producer.getMessageCount() / Math.max(1, elapsed);
        logger.info("Elapsed: {}s | Messages: {} | Rate: {}/s | Errors: {}",
                elapsed, producer.getMessageCount(), rate, producer.getErrorCount());
    }

    private List<SensorSimulator> createSensors(Config config) {
        List<SensorSimulator> sensors = new ArrayList<>();

        // Create sensors for each type
        SensorType[] types = {SensorType.TEMPERATURE, SensorType.GPS, SensorType.MOTION,
                SensorType.HUMIDITY, SensorType.PRESSURE};

        for (SensorType type : types) {
            for (int i = 0; i < config.sensorsPerType; i++) {
                String sensorId = String.format("%s-sensor-%03d", type.name().toLowerCase(), i + 1);
                sensors.add(new SensorSimulator(sensorId, type, config.noiseLevel, config.anomalyProbability));
            }
        }

        return sensors;
    }

    private Config parseArgs(String[] args) {
        Config config = new Config();

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--bootstrap-servers":
                case "-b":
                    config.bootstrapServers = args[++i];
                    break;
                case "--topic":
                case "-t":
                    config.topic = args[++i];
                    break;
                case "--sensors":
                case "-s":
                    config.sensorsPerType = Integer.parseInt(args[++i]);
                    break;
                case "--interval":
                case "-i":
                    config.intervalMs = Integer.parseInt(args[++i]);
                    break;
                case "--duration":
                case "-d":
                    config.durationSeconds = Integer.parseInt(args[++i]);
                    break;
                case "--noise":
                case "-n":
                    config.noiseLevel = Double.parseDouble(args[++i]);
                    break;
                case "--anomaly-rate":
                case "-a":
                    config.anomalyProbability = Double.parseDouble(args[++i]);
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
        System.out.println("Sensor Data Producer");
        System.out.println();
        System.out.println("Usage: java -jar sensor-producer.jar [options]");
        System.out.println();
        System.out.println("Options:");
        System.out.println("  -b, --bootstrap-servers  Kafka bootstrap servers (default: localhost:9092)");
        System.out.println("  -t, --topic             Kafka topic (default: sensor-events)");
        System.out.println("  -s, --sensors           Sensors per type (default: 5)");
        System.out.println("  -i, --interval          Reading interval in ms (default: 100)");
        System.out.println("  -d, --duration          Run duration in seconds (default: 60)");
        System.out.println("  -n, --noise             Noise level 0-1 (default: 0.05)");
        System.out.println("  -a, --anomaly-rate      Anomaly probability 0-1 (default: 0.02)");
        System.out.println("  -h, --help              Show this help");
    }

    private static class Config {
        String bootstrapServers = DEFAULT_BOOTSTRAP_SERVERS;
        String topic = DEFAULT_TOPIC;
        int sensorsPerType = DEFAULT_SENSORS_PER_TYPE;
        int intervalMs = DEFAULT_INTERVAL_MS;
        int durationSeconds = DEFAULT_DURATION_SECONDS;
        double noiseLevel = 0.05;
        double anomalyProbability = 0.02;
    }
}
