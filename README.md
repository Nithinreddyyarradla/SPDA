# SPDA - Sensor Data Processing Platform

A scalable sensor data processing platform for ingesting, processing, and analyzing high-frequency telemetry data from distributed sensors (GPS, temperature, motion, etc.).

## Architecture

```
Sensors / Simulators
        |
        v
Kafka (Event Ingestion)
        |
        v
Spark Streaming / Batch Jobs
        |
        +--> Real-Time Aggregates (Windowed Metrics)
        |
        +--> Offline Analytics (Historical Trends)
        |
        v
SQLite (Time-Series Storage)
        |
        v
Flask Dashboard + Chart.js
```

## Project Structure

```
SPDA/
├── sensor-producer/          # Java - Sensor simulators & Kafka producer
│   ├── pom.xml
│   └── src/main/java/com/spda/
│       ├── models/SensorReading.java
│       ├── SensorSimulator.java
│       ├── KafkaProducerService.java
│       └── ProducerMain.java
│
├── spark-processor/          # Java - Spark streaming & batch processing
│   ├── pom.xml
│   └── src/main/java/com/spda/
│       ├── utils/SQLiteWriter.java
│       ├── StreamProcessor.java
│       ├── BatchProcessor.java
│       ├── AnomalyDetector.java
│       └── ProcessorMain.java
│
├── dashboard/                # Python - Flask REST API + Chart.js UI
│   ├── app.py
│   ├── requirements.txt
│   ├── templates/index.html
│   └── static/js/charts.js
│
├── data/                     # SQLite database
├── scripts/                  # Setup & orchestration scripts
└── README.md
```

## Prerequisites

- **Java 17+** - For Kafka producer and Spark processing
- **Maven 3.6+** - For building Java projects
- **Python 3.8+** - For Flask dashboard
- **Apache Kafka 3.x** - For event streaming (local installation)
- **Apache Spark 3.5+** - For stream/batch processing

## Quick Start

### 1. Install Kafka Locally

Download and extract Apache Kafka:
```bash
# Download Kafka
wget https://downloads.apache.org/kafka/3.6.1/kafka_2.13-3.6.1.tgz
tar -xzf kafka_2.13-3.6.1.tgz
cd kafka_2.13-3.6.1

# Start Zookeeper
bin/zookeeper-server-start.sh config/zookeeper.properties &

# Start Kafka
bin/kafka-server-start.sh config/server.properties &
```

### 2. Setup Kafka Topic

```bash
./scripts/setup-kafka.sh
```

### 3. Build Java Projects

```bash
# Build sensor producer
cd sensor-producer
mvn clean package -DskipTests

# Build spark processor
cd ../spark-processor
mvn clean package -DskipTests
```

### 4. Setup Python Environment

```bash
cd dashboard
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 5. Start All Components

Option A - Use the start script:
```bash
./scripts/start-all.sh
```

Option B - Start individually:

```bash
# Terminal 1: Start Dashboard
cd dashboard
source venv/bin/activate
python app.py --port 5000

# Terminal 2: Start Spark Processor
java -jar spark-processor/target/spark-processor-1.0.0.jar --mode stream

# Terminal 3: Start Sensor Producer
java -cp "sensor-producer/target/sensor-producer-1.0.0.jar:sensor-producer/target/lib/*" \
    com.spda.ProducerMain --duration 300
```

### 6. View Dashboard

Open http://localhost:5000 in your browser.

## Component Details

### Sensor Producer

Simulates sensor data with configurable parameters:

```bash
java -cp "target/sensor-producer-1.0.0.jar:target/lib/*" com.spda.ProducerMain \
    --bootstrap-servers localhost:9092 \
    --topic sensor-events \
    --sensors 5 \
    --interval 100 \
    --duration 60 \
    --noise 0.05 \
    --anomaly-rate 0.02
```

**Options:**
- `-s, --sensors` - Sensors per type (default: 5)
- `-i, --interval` - Reading interval in ms (default: 100)
- `-d, --duration` - Run duration in seconds (default: 60)
- `-n, --noise` - Noise level 0-1 (default: 0.05)
- `-a, --anomaly-rate` - Anomaly probability 0-1 (default: 0.02)

### Spark Processor

Process sensor data with different modes:

```bash
# Stream mode - Real-time processing from Kafka
java -jar target/spark-processor-1.0.0.jar --mode stream

# Batch mode - Historical analytics
java -jar target/spark-processor-1.0.0.jar --mode batch

# Anomaly mode - Run anomaly detection
java -jar target/spark-processor-1.0.0.jar --mode anomaly

# All modes
java -jar target/spark-processor-1.0.0.jar --mode all
```

**Options:**
- `-m, --mode` - Processing mode: stream, batch, anomaly, all
- `-b, --bootstrap-servers` - Kafka servers (default: localhost:9092)
- `-t, --topic` - Kafka topic (default: sensor-events)
- `-d, --db` - SQLite database path (default: data/sensors.db)
- `--z-threshold` - Z-score threshold for anomalies (default: 3.0)

### Dashboard

REST API + Web UI for visualization:

```bash
python app.py --host 0.0.0.0 --port 5000 --db data/sensors.db
```

**API Endpoints:**
- `GET /api/sensors` - List all sensors
- `GET /api/sensors/<id>` - Sensor details
- `GET /api/readings` - Raw sensor readings
- `GET /api/metrics` - Windowed aggregations
- `GET /api/anomalies` - Detected anomalies
- `GET /api/summary` - Dashboard summary
- `GET /api/chart/timeseries?sensor_id=<id>` - Time series data
- `GET /api/chart/metrics?sensor_id=<id>` - Metrics chart data

## Key Features

### Data Processing
- **Event-time windowed aggregations** - Tumbling (1-min) and sliding (5-min) windows
- **Watermark handling** - 10-second watermark for late events
- **Batch analytics** - Moving averages, rate of change, threshold detection

### Anomaly Detection
- **Z-score based detection** - Statistical baseline with configurable threshold
- **Spike detection** - Identifies sudden value changes
- **Flatline detection** - Identifies stuck sensors

### Visualization
- **Real-time charts** - Auto-refreshing line charts
- **Sensor health status** - Active/inactive monitoring
- **Anomaly alerts** - Severity-based filtering

## Database Schema

### raw_readings
- `sensor_id`, `sensor_type`, `timestamp`, `value`, `values_json`
- `latitude`, `longitude`, `altitude`, `unit`, `quality`

### windowed_metrics
- `sensor_id`, `sensor_type`, `window_start`, `window_end`, `window_type`
- `count`, `min_value`, `max_value`, `avg_value`, `sum_value`, `stddev_value`

### anomalies
- `sensor_id`, `sensor_type`, `timestamp`, `value`, `expected_value`
- `deviation`, `z_score`, `anomaly_type`, `severity`

### sensor_health
- `sensor_id`, `sensor_type`, `last_seen`, `reading_count`
- `anomaly_count`, `avg_quality`, `status`

## Configuration

Environment variables:
- `KAFKA_BOOTSTRAP` - Kafka bootstrap servers
- `KAFKA_TOPIC` - Kafka topic name
- `DB_PATH` - SQLite database path
- `DASHBOARD_PORT` - Dashboard port

## Troubleshooting

### Kafka Connection Issues
```bash
# Check if Kafka is running
kafka-topics.sh --bootstrap-server localhost:9092 --list

# Check topic
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic sensor-events
```

### View Logs
```bash
# Dashboard logs
tail -f logs/dashboard.log

# Spark processor logs
tail -f logs/spark-processor.log

# Producer logs
tail -f logs/sensor-producer.log
```

### Reset Data
```bash
rm -rf data/sensors.db checkpoints/
```

## Tech Stack

- **Java 17** - Sensor producer, Spark processing
- **Apache Kafka 3.6** - Event streaming
- **Apache Spark 3.5** - Stream/batch processing
- **SQLite** - Time-series storage
- **Python Flask** - REST API
- **Chart.js** - Data visualization
