#!/usr/bin/env python3
"""
Simple Kafka consumer that writes sensor data to SQLite
"""

import json
import sqlite3
import sys
from datetime import datetime
from pathlib import Path

try:
    from kafka import KafkaConsumer
except ImportError:
    print("Installing kafka-python...")
    import subprocess
    subprocess.check_call([sys.executable, "-m", "pip", "install", "kafka-python-ng"])
    from kafka import KafkaConsumer

DB_PATH = Path(__file__).parent.parent / "data" / "sensors.db"

def init_db():
    """Initialize SQLite database with schema."""
    conn = sqlite3.connect(str(DB_PATH))
    cursor = conn.cursor()

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS raw_readings (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sensor_id TEXT NOT NULL,
            sensor_type TEXT NOT NULL,
            timestamp TEXT NOT NULL,
            value REAL,
            values_json TEXT,
            latitude REAL,
            longitude REAL,
            altitude REAL,
            unit TEXT,
            quality REAL,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS sensor_health (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sensor_id TEXT NOT NULL,
            sensor_type TEXT NOT NULL,
            last_seen TEXT,
            reading_count INTEGER DEFAULT 0,
            anomaly_count INTEGER DEFAULT 0,
            avg_quality REAL,
            status TEXT DEFAULT 'active',
            updated_at TEXT DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(sensor_id)
        )
    ''')

    cursor.execute('CREATE INDEX IF NOT EXISTS idx_raw_timestamp ON raw_readings(timestamp)')
    cursor.execute('CREATE INDEX IF NOT EXISTS idx_raw_sensor ON raw_readings(sensor_id)')

    conn.commit()
    return conn

def process_message(conn, msg):
    """Process a single Kafka message."""
    try:
        data = json.loads(msg.value.decode('utf-8'))
        cursor = conn.cursor()

        # Extract location if present
        location = data.get('location', {})
        lat = location.get('latitude') if location else None
        lng = location.get('longitude') if location else None
        alt = location.get('altitude') if location else None

        # Insert raw reading
        cursor.execute('''
            INSERT INTO raw_readings
            (sensor_id, sensor_type, timestamp, value, values_json, latitude, longitude, altitude, unit, quality)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (
            data.get('sensor_id'),
            data.get('sensor_type'),
            data.get('timestamp'),
            data.get('value'),
            json.dumps(data.get('values')) if data.get('values') else None,
            lat, lng, alt,
            data.get('unit'),
            data.get('quality')
        ))

        # Update sensor health
        cursor.execute('''
            INSERT INTO sensor_health (sensor_id, sensor_type, last_seen, reading_count, avg_quality, status)
            VALUES (?, ?, ?, 1, ?, 'active')
            ON CONFLICT(sensor_id) DO UPDATE SET
                last_seen = excluded.last_seen,
                reading_count = reading_count + 1,
                avg_quality = (avg_quality * reading_count + excluded.avg_quality) / (reading_count + 1),
                status = 'active',
                updated_at = CURRENT_TIMESTAMP
        ''', (
            data.get('sensor_id'),
            data.get('sensor_type'),
            data.get('timestamp'),
            data.get('quality', 1.0)
        ))

        return True
    except Exception as e:
        print(f"Error processing message: {e}")
        return False

def main():
    print("=== SPDA Kafka Consumer ===")
    print(f"Database: {DB_PATH}")

    # Ensure data directory exists
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)

    conn = init_db()
    print("Database initialized")

    consumer = KafkaConsumer(
        'sensor-events',
        bootstrap_servers=['localhost:9092'],
        auto_offset_reset='latest',
        enable_auto_commit=True,
        group_id='spda-dashboard-consumer',
        value_deserializer=lambda x: x
    )

    print("Connected to Kafka, consuming messages...")

    count = 0
    batch_size = 100

    try:
        for message in consumer:
            if process_message(conn, message):
                count += 1
                if count % batch_size == 0:
                    conn.commit()
                    print(f"Processed {count} messages")
    except KeyboardInterrupt:
        print(f"\nStopping... Total processed: {count}")
    finally:
        conn.commit()
        conn.close()
        consumer.close()

if __name__ == '__main__':
    main()
