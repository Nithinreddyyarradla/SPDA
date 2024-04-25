package com.spda;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.spda.models.SensorReading;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

public class KafkaProducerService implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(KafkaProducerService.class);

    private final KafkaProducer<String, String> producer;
    private final ObjectMapper objectMapper;
    private final String topic;
    private final AtomicLong messageCount;
    private final AtomicLong errorCount;

    public KafkaProducerService(String bootstrapServers, String topic) {
        this.topic = topic;
        this.messageCount = new AtomicLong(0);
        this.errorCount = new AtomicLong(0);

        // Configure ObjectMapper for JSON serialization
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
        this.objectMapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

        // Configure Kafka producer
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // Performance tuning
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);

        // Compression
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "gzip");

        // Idempotence for exactly-once semantics
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        this.producer = new KafkaProducer<>(props);
        logger.info("Kafka producer initialized for topic: {} at {}", topic, bootstrapServers);
    }

    public CompletableFuture<RecordMetadata> sendAsync(SensorReading reading) {
        CompletableFuture<RecordMetadata> future = new CompletableFuture<>();

        try {
            String key = reading.getSensorId();
            String value = objectMapper.writeValueAsString(reading);

            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);

            // Add headers for metadata
            record.headers().add("sensor_type", reading.getSensorType().name().getBytes());
            record.headers().add("timestamp", String.valueOf(reading.getTimestamp().toEpochMilli()).getBytes());

            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    errorCount.incrementAndGet();
                    logger.error("Failed to send message for sensor {}: {}", key, exception.getMessage());
                    future.completeExceptionally(exception);
                } else {
                    long count = messageCount.incrementAndGet();
                    if (count % 1000 == 0) {
                        logger.info("Sent {} messages. Latest: partition={}, offset={}",
                                count, metadata.partition(), metadata.offset());
                    }
                    future.complete(metadata);
                }
            });

        } catch (Exception e) {
            errorCount.incrementAndGet();
            logger.error("Error serializing sensor reading: {}", e.getMessage());
            future.completeExceptionally(e);
        }

        return future;
    }

    public void send(SensorReading reading) {
        sendAsync(reading).join();
    }

    public void sendBatch(Iterable<SensorReading> readings) {
        for (SensorReading reading : readings) {
            sendAsync(reading);
        }
        flush();
    }

    public void flush() {
        producer.flush();
    }

    public long getMessageCount() {
        return messageCount.get();
    }

    public long getErrorCount() {
        return errorCount.get();
    }

    public void printStats() {
        logger.info("Producer Stats - Messages sent: {}, Errors: {}",
                messageCount.get(), errorCount.get());
    }

    @Override
    public void close() {
        logger.info("Closing Kafka producer...");
        printStats();
        producer.flush();
        producer.close();
        logger.info("Kafka producer closed");
    }

    // Builder for convenient configuration
    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String bootstrapServers = "localhost:9092";
        private String topic = "sensor-events";

        public Builder bootstrapServers(String bootstrapServers) {
            this.bootstrapServers = bootstrapServers;
            return this;
        }

        public Builder topic(String topic) {
            this.topic = topic;
            return this;
        }

        public KafkaProducerService build() {
            return new KafkaProducerService(bootstrapServers, topic);
        }
    }
}
