#!/bin/bash
#
# SPDA - Kafka Setup Script
# This script sets up Kafka topics for the sensor data platform
#

set -e

# Configuration
KAFKA_HOME="${KAFKA_HOME:-/usr/local/kafka}"
BOOTSTRAP_SERVER="${BOOTSTRAP_SERVER:-localhost:9092}"
TOPIC_NAME="sensor-events"
PARTITIONS=3
REPLICATION_FACTOR=1

echo "============================================"
echo "SPDA - Kafka Setup"
echo "============================================"
echo "Kafka Home: $KAFKA_HOME"
echo "Bootstrap Server: $BOOTSTRAP_SERVER"
echo "Topic: $TOPIC_NAME"
echo ""

# Check if Kafka is available
if ! command -v kafka-topics.sh &> /dev/null && [ ! -f "$KAFKA_HOME/bin/kafka-topics.sh" ]; then
    echo "Error: Kafka scripts not found."
    echo "Please set KAFKA_HOME or ensure kafka-topics.sh is in PATH"
    exit 1
fi

# Determine kafka-topics command
if command -v kafka-topics.sh &> /dev/null; then
    KAFKA_TOPICS="kafka-topics.sh"
else
    KAFKA_TOPICS="$KAFKA_HOME/bin/kafka-topics.sh"
fi

echo "Using: $KAFKA_TOPICS"
echo ""

# Check if Kafka is running
echo "Checking Kafka connection..."
if ! $KAFKA_TOPICS --bootstrap-server $BOOTSTRAP_SERVER --list &> /dev/null; then
    echo "Error: Cannot connect to Kafka at $BOOTSTRAP_SERVER"
    echo "Please ensure Kafka is running."
    echo ""
    echo "To start Kafka locally:"
    echo "  1. Start Zookeeper: zookeeper-server-start.sh config/zookeeper.properties"
    echo "  2. Start Kafka: kafka-server-start.sh config/server.properties"
    exit 1
fi
echo "Kafka connection OK"
echo ""

# Create topic if it doesn't exist
echo "Creating topic: $TOPIC_NAME"
if $KAFKA_TOPICS --bootstrap-server $BOOTSTRAP_SERVER --list | grep -q "^${TOPIC_NAME}$"; then
    echo "Topic '$TOPIC_NAME' already exists"
else
    $KAFKA_TOPICS --bootstrap-server $BOOTSTRAP_SERVER \
        --create \
        --topic $TOPIC_NAME \
        --partitions $PARTITIONS \
        --replication-factor $REPLICATION_FACTOR \
        --config retention.ms=86400000 \
        --config cleanup.policy=delete
    echo "Topic '$TOPIC_NAME' created successfully"
fi

# Display topic info
echo ""
echo "Topic Details:"
$KAFKA_TOPICS --bootstrap-server $BOOTSTRAP_SERVER --describe --topic $TOPIC_NAME

echo ""
echo "============================================"
echo "Kafka setup complete!"
echo "============================================"
echo ""
echo "To produce test messages:"
echo "  kafka-console-producer.sh --bootstrap-server $BOOTSTRAP_SERVER --topic $TOPIC_NAME"
echo ""
echo "To consume messages:"
echo "  kafka-console-consumer.sh --bootstrap-server $BOOTSTRAP_SERVER --topic $TOPIC_NAME --from-beginning"
