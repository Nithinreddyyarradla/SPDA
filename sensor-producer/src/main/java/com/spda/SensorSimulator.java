package com.spda;

import com.spda.models.SensorReading;
import com.spda.models.SensorReading.SensorType;
import com.spda.models.SensorReading.Location;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;

public class SensorSimulator {

    private static final Logger logger = LoggerFactory.getLogger(SensorSimulator.class);

    private final String sensorId;
    private final SensorType sensorType;
    private final Random random;

    // State for realistic simulations
    private double currentTemperature;
    private double currentLatitude;
    private double currentLongitude;
    private double currentAltitude;
    private double[] currentAcceleration;

    // Configuration
    private final double noiseLevel;
    private final double anomalyProbability;

    public SensorSimulator(String sensorId, SensorType sensorType) {
        this(sensorId, sensorType, 0.05, 0.02);
    }

    public SensorSimulator(String sensorId, SensorType sensorType, double noiseLevel, double anomalyProbability) {
        this.sensorId = sensorId;
        this.sensorType = sensorType;
        this.noiseLevel = noiseLevel;
        this.anomalyProbability = anomalyProbability;
        this.random = new Random();

        initializeState();
        logger.info("Initialized {} sensor: {}", sensorType, sensorId);
    }

    private void initializeState() {
        switch (sensorType) {
            case TEMPERATURE:
                currentTemperature = 20.0 + random.nextGaussian() * 5;
                break;
            case GPS:
                currentLatitude = 37.7749 + random.nextGaussian() * 0.01;
                currentLongitude = -122.4194 + random.nextGaussian() * 0.01;
                currentAltitude = 10.0 + random.nextGaussian() * 5;
                break;
            case MOTION:
                currentAcceleration = new double[]{0.0, 0.0, 9.81};
                break;
            case HUMIDITY:
                currentTemperature = 50.0 + random.nextGaussian() * 10;
                break;
            case PRESSURE:
                currentTemperature = 1013.25 + random.nextGaussian() * 5;
                break;
        }
    }

    public SensorReading generateReading() {
        return generateReading(Instant.now());
    }

    public SensorReading generateReading(Instant timestamp) {
        boolean isAnomaly = random.nextDouble() < anomalyProbability;

        switch (sensorType) {
            case TEMPERATURE:
                return generateTemperatureReading(timestamp, isAnomaly);
            case GPS:
                return generateGpsReading(timestamp, isAnomaly);
            case MOTION:
                return generateMotionReading(timestamp, isAnomaly);
            case HUMIDITY:
                return generateHumidityReading(timestamp, isAnomaly);
            case PRESSURE:
                return generatePressureReading(timestamp, isAnomaly);
            default:
                throw new IllegalStateException("Unknown sensor type: " + sensorType);
        }
    }

    private SensorReading generateTemperatureReading(Instant timestamp, boolean isAnomaly) {
        // Simulate gradual temperature change with noise
        double drift = random.nextGaussian() * 0.1;
        double noise = random.nextGaussian() * noiseLevel * 2;

        currentTemperature += drift;
        // Keep temperature in realistic range
        currentTemperature = Math.max(-20, Math.min(50, currentTemperature));

        double value = currentTemperature + noise;

        // Inject anomaly
        if (isAnomaly) {
            value += (random.nextBoolean() ? 1 : -1) * (10 + random.nextDouble() * 10);
            logger.debug("Injecting temperature anomaly: {}", value);
        }

        double quality = isAnomaly ? 0.5 : calculateQuality(noise);

        return SensorReading.builder()
                .sensorId(sensorId)
                .sensorType(SensorType.TEMPERATURE)
                .timestamp(timestamp)
                .value(Math.round(value * 100.0) / 100.0)
                .unit("celsius")
                .quality(quality)
                .build();
    }

    private SensorReading generateGpsReading(Instant timestamp, boolean isAnomaly) {
        // Simulate movement with drift
        double latDrift = random.nextGaussian() * 0.0001;
        double lngDrift = random.nextGaussian() * 0.0001;
        double altDrift = random.nextGaussian() * 0.5;

        currentLatitude += latDrift;
        currentLongitude += lngDrift;
        currentAltitude += altDrift;
        currentAltitude = Math.max(0, currentAltitude);

        double lat = currentLatitude;
        double lng = currentLongitude;
        double alt = currentAltitude;

        // Add GPS noise
        lat += random.nextGaussian() * noiseLevel * 0.0001;
        lng += random.nextGaussian() * noiseLevel * 0.0001;
        alt += random.nextGaussian() * noiseLevel * 2;

        // Inject anomaly (GPS jump)
        if (isAnomaly) {
            lat += (random.nextBoolean() ? 1 : -1) * random.nextDouble() * 0.01;
            lng += (random.nextBoolean() ? 1 : -1) * random.nextDouble() * 0.01;
            logger.debug("Injecting GPS anomaly at: {}, {}", lat, lng);
        }

        double quality = isAnomaly ? 0.3 : calculateQuality(Math.abs(latDrift) + Math.abs(lngDrift));

        Map<String, Double> values = new LinkedHashMap<>();
        values.put("latitude", Math.round(lat * 1000000.0) / 1000000.0);
        values.put("longitude", Math.round(lng * 1000000.0) / 1000000.0);
        values.put("altitude", Math.round(alt * 100.0) / 100.0);
        values.put("speed", Math.abs(random.nextGaussian() * 2));
        values.put("bearing", random.nextDouble() * 360);

        return SensorReading.builder()
                .sensorId(sensorId)
                .sensorType(SensorType.GPS)
                .timestamp(timestamp)
                .value(0)
                .values(values)
                .location(lat, lng, alt)
                .unit("coordinates")
                .quality(quality)
                .build();
    }

    private SensorReading generateMotionReading(Instant timestamp, boolean isAnomaly) {
        // Simulate 3-axis accelerometer
        double noiseX = random.nextGaussian() * noiseLevel;
        double noiseY = random.nextGaussian() * noiseLevel;
        double noiseZ = random.nextGaussian() * noiseLevel;

        currentAcceleration[0] += random.nextGaussian() * 0.1 - currentAcceleration[0] * 0.1;
        currentAcceleration[1] += random.nextGaussian() * 0.1 - currentAcceleration[1] * 0.1;
        currentAcceleration[2] = 9.81 + random.nextGaussian() * 0.1;

        double ax = currentAcceleration[0] + noiseX;
        double ay = currentAcceleration[1] + noiseY;
        double az = currentAcceleration[2] + noiseZ;

        // Inject anomaly (sudden movement/impact)
        if (isAnomaly) {
            double impact = 5 + random.nextDouble() * 10;
            ax += (random.nextBoolean() ? 1 : -1) * impact;
            ay += (random.nextBoolean() ? 1 : -1) * impact;
            az += (random.nextBoolean() ? 1 : -1) * impact;
            logger.debug("Injecting motion anomaly - impact detected");
        }

        double magnitude = Math.sqrt(ax * ax + ay * ay + az * az);
        double quality = isAnomaly ? 0.4 : calculateQuality(Math.abs(magnitude - 9.81) / 9.81);

        Map<String, Double> values = new LinkedHashMap<>();
        values.put("ax", Math.round(ax * 1000.0) / 1000.0);
        values.put("ay", Math.round(ay * 1000.0) / 1000.0);
        values.put("az", Math.round(az * 1000.0) / 1000.0);
        values.put("magnitude", Math.round(magnitude * 1000.0) / 1000.0);

        return SensorReading.builder()
                .sensorId(sensorId)
                .sensorType(SensorType.MOTION)
                .timestamp(timestamp)
                .value(Math.round(magnitude * 1000.0) / 1000.0)
                .values(values)
                .unit("m/s2")
                .quality(quality)
                .build();
    }

    private SensorReading generateHumidityReading(Instant timestamp, boolean isAnomaly) {
        double drift = random.nextGaussian() * 0.5;
        double noise = random.nextGaussian() * noiseLevel * 3;

        currentTemperature += drift;
        currentTemperature = Math.max(0, Math.min(100, currentTemperature));

        double value = currentTemperature + noise;
        value = Math.max(0, Math.min(100, value));

        if (isAnomaly) {
            value = random.nextBoolean() ? Math.min(100, value + 30) : Math.max(0, value - 30);
            logger.debug("Injecting humidity anomaly: {}", value);
        }

        double quality = isAnomaly ? 0.5 : calculateQuality(noise);

        return SensorReading.builder()
                .sensorId(sensorId)
                .sensorType(SensorType.HUMIDITY)
                .timestamp(timestamp)
                .value(Math.round(value * 100.0) / 100.0)
                .unit("percent")
                .quality(quality)
                .build();
    }

    private SensorReading generatePressureReading(Instant timestamp, boolean isAnomaly) {
        double drift = random.nextGaussian() * 0.2;
        double noise = random.nextGaussian() * noiseLevel * 2;

        currentTemperature += drift;
        currentTemperature = Math.max(950, Math.min(1050, currentTemperature));

        double value = currentTemperature + noise;

        if (isAnomaly) {
            value += (random.nextBoolean() ? 1 : -1) * (20 + random.nextDouble() * 20);
            logger.debug("Injecting pressure anomaly: {}", value);
        }

        double quality = isAnomaly ? 0.5 : calculateQuality(noise);

        return SensorReading.builder()
                .sensorId(sensorId)
                .sensorType(SensorType.PRESSURE)
                .timestamp(timestamp)
                .value(Math.round(value * 100.0) / 100.0)
                .unit("hPa")
                .quality(quality)
                .build();
    }

    private double calculateQuality(double noise) {
        double normalizedNoise = Math.abs(noise) / (noiseLevel * 5);
        return Math.max(0.6, Math.min(1.0, 1.0 - normalizedNoise));
    }

    public String getSensorId() {
        return sensorId;
    }

    public SensorType getSensorType() {
        return sensorType;
    }

    // Factory methods for creating multiple sensors
    public static List<SensorSimulator> createSensorFleet(int count, SensorType type) {
        List<SensorSimulator> sensors = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String id = String.format("%s-%03d", type.name().toLowerCase(), i + 1);
            sensors.add(new SensorSimulator(id, type));
        }
        return sensors;
    }

    public static List<SensorSimulator> createMixedFleet(int countPerType) {
        List<SensorSimulator> sensors = new ArrayList<>();
        for (SensorType type : SensorType.values()) {
            sensors.addAll(createSensorFleet(countPerType, type));
        }
        return sensors;
    }

    // Generate batch of readings with slight time offsets
    public List<SensorReading> generateBatch(int count, long intervalMs) {
        List<SensorReading> readings = new ArrayList<>();
        Instant baseTime = Instant.now();

        for (int i = 0; i < count; i++) {
            Instant timestamp = baseTime.plusMillis(i * intervalMs);
            readings.add(generateReading(timestamp));
        }

        return readings;
    }
}
