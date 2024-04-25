#!/bin/bash
#
# SPDA - Start All Components
# This script starts all components of the sensor data platform
#

set -e

# Get script directory
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

# Configuration
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"
KAFKA_TOPIC="${KAFKA_TOPIC:-sensor-events}"
DB_PATH="${DB_PATH:-$PROJECT_ROOT/data/sensors.db}"
DASHBOARD_PORT="${DASHBOARD_PORT:-5000}"

echo "============================================"
echo "SPDA - Starting All Components"
echo "============================================"
echo "Project Root: $PROJECT_ROOT"
echo "Kafka: $KAFKA_BOOTSTRAP"
echo "Topic: $KAFKA_TOPIC"
echo "Database: $DB_PATH"
echo "Dashboard Port: $DASHBOARD_PORT"
echo ""

# Create necessary directories
mkdir -p "$PROJECT_ROOT/data"
mkdir -p "$PROJECT_ROOT/checkpoints"
mkdir -p "$PROJECT_ROOT/logs"

# Function to check if a command exists
check_command() {
    if ! command -v "$1" &> /dev/null; then
        echo "Error: $1 is not installed"
        return 1
    fi
    return 0
}

# Check prerequisites
echo "Checking prerequisites..."
check_command java || exit 1
check_command mvn || exit 1
check_command python3 || exit 1
echo "Prerequisites OK"
echo ""

# Build Maven projects if needed
build_if_needed() {
    local project_dir="$1"
    local project_name="$2"

    if [ ! -f "$project_dir/target/"*.jar ]; then
        echo "Building $project_name..."
        cd "$project_dir"
        mvn clean package -DskipTests -q
        cd "$PROJECT_ROOT"
        echo "$project_name built successfully"
    else
        echo "$project_name already built"
    fi
}

echo "Building Java projects..."
build_if_needed "$PROJECT_ROOT/sensor-producer" "sensor-producer"
build_if_needed "$PROJECT_ROOT/spark-processor" "spark-processor"
echo ""

# Install Python dependencies if needed
echo "Setting up Python environment..."
cd "$PROJECT_ROOT/dashboard"
if [ ! -d "venv" ]; then
    python3 -m venv venv
fi
source venv/bin/activate
pip install -q -r requirements.txt
cd "$PROJECT_ROOT"
echo "Python environment ready"
echo ""

# Start components
echo "============================================"
echo "Starting components..."
echo "============================================"
echo ""

# 1. Start Dashboard (background)
echo "Starting Dashboard..."
cd "$PROJECT_ROOT/dashboard"
source venv/bin/activate
python3 app.py --port $DASHBOARD_PORT --db "$DB_PATH" > "$PROJECT_ROOT/logs/dashboard.log" 2>&1 &
DASHBOARD_PID=$!
echo "Dashboard started (PID: $DASHBOARD_PID)"
cd "$PROJECT_ROOT"

# 2. Start Spark Processor (background)
echo "Starting Spark Processor..."
SPARK_JAR=$(ls "$PROJECT_ROOT/spark-processor/target/"*-1.0.0.jar 2>/dev/null | head -1)
if [ -n "$SPARK_JAR" ]; then
    java -jar "$SPARK_JAR" \
        --mode stream \
        --bootstrap-servers "$KAFKA_BOOTSTRAP" \
        --topic "$KAFKA_TOPIC" \
        --db "$DB_PATH" \
        --checkpoint "$PROJECT_ROOT/checkpoints" \
        > "$PROJECT_ROOT/logs/spark-processor.log" 2>&1 &
    SPARK_PID=$!
    echo "Spark Processor started (PID: $SPARK_PID)"
else
    echo "Warning: Spark processor JAR not found"
fi

# Wait a moment for services to initialize
sleep 3

# 3. Start Sensor Producer
echo "Starting Sensor Producer..."
PRODUCER_JAR=$(ls "$PROJECT_ROOT/sensor-producer/target/sensor-producer-1.0.0.jar" 2>/dev/null)
if [ -n "$PRODUCER_JAR" ]; then
    java -cp "$PRODUCER_JAR:$PROJECT_ROOT/sensor-producer/target/lib/*" \
        com.spda.ProducerMain \
        --bootstrap-servers "$KAFKA_BOOTSTRAP" \
        --topic "$KAFKA_TOPIC" \
        --sensors 3 \
        --interval 500 \
        --duration 300 \
        > "$PROJECT_ROOT/logs/sensor-producer.log" 2>&1 &
    PRODUCER_PID=$!
    echo "Sensor Producer started (PID: $PRODUCER_PID)"
else
    echo "Warning: Sensor producer JAR not found"
fi

echo ""
echo "============================================"
echo "All components started!"
echo "============================================"
echo ""
echo "Dashboard: http://localhost:$DASHBOARD_PORT"
echo ""
echo "Logs:"
echo "  Dashboard: $PROJECT_ROOT/logs/dashboard.log"
echo "  Spark: $PROJECT_ROOT/logs/spark-processor.log"
echo "  Producer: $PROJECT_ROOT/logs/sensor-producer.log"
echo ""
echo "To stop all components, run: ./scripts/stop-all.sh"
echo ""

# Save PIDs for stop script
echo "$DASHBOARD_PID" > "$PROJECT_ROOT/logs/dashboard.pid"
echo "$SPARK_PID" > "$PROJECT_ROOT/logs/spark.pid" 2>/dev/null || true
echo "$PRODUCER_PID" > "$PROJECT_ROOT/logs/producer.pid" 2>/dev/null || true

# Optionally wait for user input
read -p "Press Enter to stop all components..."

# Cleanup
echo "Stopping components..."
kill $DASHBOARD_PID 2>/dev/null || true
kill $SPARK_PID 2>/dev/null || true
kill $PRODUCER_PID 2>/dev/null || true
echo "All components stopped"
