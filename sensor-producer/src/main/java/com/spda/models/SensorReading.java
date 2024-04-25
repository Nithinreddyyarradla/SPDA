package com.spda.models;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;

public class SensorReading {

    public enum SensorType {
        GPS,
        TEMPERATURE,
        MOTION,
        HUMIDITY,
        PRESSURE
    }

    @JsonProperty("sensor_id")
    private String sensorId;

    @JsonProperty("sensor_type")
    private SensorType sensorType;

    @JsonProperty("timestamp")
    @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", timezone = "UTC")
    private Instant timestamp;

    @JsonProperty("value")
    private double value;

    @JsonProperty("values")
    private Map<String, Double> values;

    @JsonProperty("location")
    private Location location;

    @JsonProperty("unit")
    private String unit;

    @JsonProperty("quality")
    private double quality;

    public SensorReading() {
    }

    public SensorReading(String sensorId, SensorType sensorType, Instant timestamp,
                         double value, Map<String, Double> values, Location location,
                         String unit, double quality) {
        this.sensorId = sensorId;
        this.sensorType = sensorType;
        this.timestamp = timestamp;
        this.value = value;
        this.values = values;
        this.location = location;
        this.unit = unit;
        this.quality = quality;
    }

    public static class Location {
        @JsonProperty("latitude")
        private double latitude;

        @JsonProperty("longitude")
        private double longitude;

        @JsonProperty("altitude")
        private Double altitude;

        public Location() {
        }

        public Location(double latitude, double longitude, Double altitude) {
            this.latitude = latitude;
            this.longitude = longitude;
            this.altitude = altitude;
        }

        public double getLatitude() {
            return latitude;
        }

        public void setLatitude(double latitude) {
            this.latitude = latitude;
        }

        public double getLongitude() {
            return longitude;
        }

        public void setLongitude(double longitude) {
            this.longitude = longitude;
        }

        public Double getAltitude() {
            return altitude;
        }

        public void setAltitude(Double altitude) {
            this.altitude = altitude;
        }

        @Override
        public String toString() {
            return String.format("Location{lat=%.6f, lng=%.6f, alt=%s}",
                    latitude, longitude, altitude != null ? altitude : "N/A");
        }
    }

    // Builder pattern for convenient construction
    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String sensorId;
        private SensorType sensorType;
        private Instant timestamp;
        private double value;
        private Map<String, Double> values;
        private Location location;
        private String unit;
        private double quality = 1.0;

        public Builder sensorId(String sensorId) {
            this.sensorId = sensorId;
            return this;
        }

        public Builder sensorType(SensorType sensorType) {
            this.sensorType = sensorType;
            return this;
        }

        public Builder timestamp(Instant timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public Builder value(double value) {
            this.value = value;
            return this;
        }

        public Builder values(Map<String, Double> values) {
            this.values = values;
            return this;
        }

        public Builder location(Location location) {
            this.location = location;
            return this;
        }

        public Builder location(double lat, double lng) {
            this.location = new Location(lat, lng, null);
            return this;
        }

        public Builder location(double lat, double lng, double alt) {
            this.location = new Location(lat, lng, alt);
            return this;
        }

        public Builder unit(String unit) {
            this.unit = unit;
            return this;
        }

        public Builder quality(double quality) {
            this.quality = quality;
            return this;
        }

        public SensorReading build() {
            Objects.requireNonNull(sensorId, "sensorId is required");
            Objects.requireNonNull(sensorType, "sensorType is required");
            if (timestamp == null) {
                timestamp = Instant.now();
            }
            return new SensorReading(sensorId, sensorType, timestamp, value, values, location, unit, quality);
        }
    }

    // Getters and Setters
    public String getSensorId() {
        return sensorId;
    }

    public void setSensorId(String sensorId) {
        this.sensorId = sensorId;
    }

    public SensorType getSensorType() {
        return sensorType;
    }

    public void setSensorType(SensorType sensorType) {
        this.sensorType = sensorType;
    }

    public Instant getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Instant timestamp) {
        this.timestamp = timestamp;
    }

    public double getValue() {
        return value;
    }

    public void setValue(double value) {
        this.value = value;
    }

    public Map<String, Double> getValues() {
        return values;
    }

    public void setValues(Map<String, Double> values) {
        this.values = values;
    }

    public Location getLocation() {
        return location;
    }

    public void setLocation(Location location) {
        this.location = location;
    }

    public String getUnit() {
        return unit;
    }

    public void setUnit(String unit) {
        this.unit = unit;
    }

    public double getQuality() {
        return quality;
    }

    public void setQuality(double quality) {
        this.quality = quality;
    }

    @Override
    public String toString() {
        return String.format("SensorReading{id='%s', type=%s, ts=%s, value=%.4f, unit='%s', quality=%.2f}",
                sensorId, sensorType, timestamp, value, unit, quality);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        SensorReading that = (SensorReading) o;
        return Double.compare(that.value, value) == 0 &&
                Double.compare(that.quality, quality) == 0 &&
                Objects.equals(sensorId, that.sensorId) &&
                sensorType == that.sensorType &&
                Objects.equals(timestamp, that.timestamp);
    }

    @Override
    public int hashCode() {
        return Objects.hash(sensorId, sensorType, timestamp, value, quality);
    }
}
