#!/bin/bash
#
# SPDA - Stop All Components
#

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"
LOGS_DIR="$PROJECT_ROOT/logs"

echo "============================================"
echo "SPDA - Stopping All Components"
echo "============================================"

# Stop using saved PIDs
stop_component() {
    local name="$1"
    local pid_file="$LOGS_DIR/$2.pid"

    if [ -f "$pid_file" ]; then
        local pid=$(cat "$pid_file")
        if kill -0 "$pid" 2>/dev/null; then
            echo "Stopping $name (PID: $pid)..."
            kill "$pid" 2>/dev/null
            sleep 1
            # Force kill if still running
            if kill -0 "$pid" 2>/dev/null; then
                kill -9 "$pid" 2>/dev/null
            fi
            echo "$name stopped"
        else
            echo "$name not running"
        fi
        rm -f "$pid_file"
    else
        echo "$name PID file not found"
    fi
}

stop_component "Dashboard" "dashboard"
stop_component "Spark Processor" "spark"
stop_component "Sensor Producer" "producer"

# Also try to kill any remaining Java processes from this project
echo ""
echo "Checking for remaining processes..."

# Kill any remaining sensor-producer or spark-processor Java processes
pkill -f "sensor-producer" 2>/dev/null && echo "Killed remaining sensor-producer processes" || true
pkill -f "spark-processor" 2>/dev/null && echo "Killed remaining spark-processor processes" || true
pkill -f "SPDA.*app.py" 2>/dev/null && echo "Killed remaining dashboard processes" || true

echo ""
echo "============================================"
echo "All components stopped"
echo "============================================"
