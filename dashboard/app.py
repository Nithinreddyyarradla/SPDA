#!/usr/bin/env python3
"""
SPDA Dashboard - Flask REST API and Web UI for Sensor Data Visualization
"""

import sqlite3
import json
from datetime import datetime, timedelta
from pathlib import Path
from flask import Flask, jsonify, request, render_template, g
from flask_cors import CORS

app = Flask(__name__)
CORS(app)

# Configuration
DB_PATH = Path(__file__).parent.parent / "data" / "sensors.db"


def get_db():
    """Get database connection for current request."""
    if 'db' not in g:
        g.db = sqlite3.connect(str(DB_PATH))
        g.db.row_factory = sqlite3.Row
    return g.db


@app.teardown_appcontext
def close_db(exception):
    """Close database connection at end of request."""
    db = g.pop('db', None)
    if db is not None:
        db.close()


def dict_from_row(row):
    """Convert sqlite3.Row to dictionary."""
    return dict(zip(row.keys(), row)) if row else None


# ============== Web UI Routes ==============

@app.route('/')
def index():
    """Main dashboard page."""
    return render_template('index.html')


# ============== REST API Routes ==============

@app.route('/api/sensors')
def get_sensors():
    """Get list of all sensors with their status."""
    db = get_db()
    cursor = db.execute('''
        SELECT
            sensor_id,
            sensor_type,
            last_seen,
            reading_count,
            anomaly_count,
            avg_quality,
            status
        FROM sensor_health
        ORDER BY sensor_type, sensor_id
    ''')
    sensors = [dict_from_row(row) for row in cursor.fetchall()]
    return jsonify({'sensors': sensors, 'count': len(sensors)})


@app.route('/api/sensors/<sensor_id>')
def get_sensor_detail(sensor_id):
    """Get detailed information for a specific sensor."""
    db = get_db()

    # Get health info
    cursor = db.execute('''
        SELECT * FROM sensor_health WHERE sensor_id = ?
    ''', (sensor_id,))
    health = dict_from_row(cursor.fetchone())

    # Get latest readings
    cursor = db.execute('''
        SELECT * FROM raw_readings
        WHERE sensor_id = ?
        ORDER BY timestamp DESC
        LIMIT 100
    ''', (sensor_id,))
    readings = [dict_from_row(row) for row in cursor.fetchall()]

    # Get recent anomalies
    cursor = db.execute('''
        SELECT * FROM anomalies
        WHERE sensor_id = ?
        ORDER BY timestamp DESC
        LIMIT 20
    ''', (sensor_id,))
    anomalies = [dict_from_row(row) for row in cursor.fetchall()]

    return jsonify({
        'sensor_id': sensor_id,
        'health': health,
        'readings': readings,
        'anomalies': anomalies
    })


@app.route('/api/readings')
def get_readings():
    """Get raw sensor readings with optional filters."""
    db = get_db()

    sensor_id = request.args.get('sensor_id')
    sensor_type = request.args.get('sensor_type')
    minutes = int(request.args.get('minutes', 60))
    limit = int(request.args.get('limit', 1000))

    since = (datetime.utcnow() - timedelta(minutes=minutes)).isoformat()

    query = 'SELECT * FROM raw_readings WHERE timestamp > ?'
    params = [since]

    if sensor_id:
        query += ' AND sensor_id = ?'
        params.append(sensor_id)
    if sensor_type:
        query += ' AND sensor_type = ?'
        params.append(sensor_type)

    query += ' ORDER BY timestamp DESC LIMIT ?'
    params.append(limit)

    cursor = db.execute(query, params)
    readings = [dict_from_row(row) for row in cursor.fetchall()]

    return jsonify({'readings': readings, 'count': len(readings)})


@app.route('/api/readings/<sensor_id>')
def get_sensor_readings(sensor_id):
    """Get readings for a specific sensor."""
    db = get_db()

    minutes = int(request.args.get('minutes', 60))
    limit = int(request.args.get('limit', 500))
    since = (datetime.utcnow() - timedelta(minutes=minutes)).isoformat()

    cursor = db.execute('''
        SELECT * FROM raw_readings
        WHERE sensor_id = ? AND timestamp > ?
        ORDER BY timestamp DESC
        LIMIT ?
    ''', (sensor_id, since, limit))

    readings = [dict_from_row(row) for row in cursor.fetchall()]
    return jsonify({'sensor_id': sensor_id, 'readings': readings, 'count': len(readings)})


@app.route('/api/metrics')
def get_metrics():
    """Get windowed aggregation metrics."""
    db = get_db()

    sensor_id = request.args.get('sensor_id')
    sensor_type = request.args.get('sensor_type')
    window_type = request.args.get('window_type')
    minutes = int(request.args.get('minutes', 60))
    limit = int(request.args.get('limit', 500))

    since = (datetime.utcnow() - timedelta(minutes=minutes)).isoformat()

    query = 'SELECT * FROM windowed_metrics WHERE window_start > ?'
    params = [since]

    if sensor_id:
        query += ' AND sensor_id = ?'
        params.append(sensor_id)
    if sensor_type:
        query += ' AND sensor_type = ?'
        params.append(sensor_type)
    if window_type:
        query += ' AND window_type = ?'
        params.append(window_type)

    query += ' ORDER BY window_start DESC LIMIT ?'
    params.append(limit)

    cursor = db.execute(query, params)
    metrics = [dict_from_row(row) for row in cursor.fetchall()]

    return jsonify({'metrics': metrics, 'count': len(metrics)})


@app.route('/api/anomalies')
def get_anomalies():
    """Get detected anomalies."""
    db = get_db()

    sensor_id = request.args.get('sensor_id')
    sensor_type = request.args.get('sensor_type')
    severity = request.args.get('severity')
    anomaly_type = request.args.get('anomaly_type')
    minutes = int(request.args.get('minutes', 1440))  # Default 24 hours
    limit = int(request.args.get('limit', 200))

    since = (datetime.utcnow() - timedelta(minutes=minutes)).isoformat()

    query = 'SELECT * FROM anomalies WHERE timestamp > ?'
    params = [since]

    if sensor_id:
        query += ' AND sensor_id = ?'
        params.append(sensor_id)
    if sensor_type:
        query += ' AND sensor_type = ?'
        params.append(sensor_type)
    if severity:
        query += ' AND severity = ?'
        params.append(severity)
    if anomaly_type:
        query += ' AND anomaly_type = ?'
        params.append(anomaly_type)

    query += ' ORDER BY timestamp DESC LIMIT ?'
    params.append(limit)

    cursor = db.execute(query, params)
    anomalies = [dict_from_row(row) for row in cursor.fetchall()]

    return jsonify({'anomalies': anomalies, 'count': len(anomalies)})


@app.route('/api/summary')
def get_summary():
    """Get dashboard summary statistics."""
    db = get_db()

    # Total sensors
    cursor = db.execute('SELECT COUNT(DISTINCT sensor_id) as count FROM sensor_health')
    total_sensors = cursor.fetchone()['count']

    # Active sensors (seen in last 5 minutes)
    five_mins_ago = (datetime.utcnow() - timedelta(minutes=5)).isoformat()
    cursor = db.execute('''
        SELECT COUNT(*) as count FROM sensor_health
        WHERE last_seen > ? AND status = 'active'
    ''', (five_mins_ago,))
    active_sensors = cursor.fetchone()['count']

    # Total readings (last hour)
    one_hour_ago = (datetime.utcnow() - timedelta(hours=1)).isoformat()
    cursor = db.execute('''
        SELECT COUNT(*) as count FROM raw_readings WHERE timestamp > ?
    ''', (one_hour_ago,))
    readings_last_hour = cursor.fetchone()['count']

    # Anomalies (last hour)
    cursor = db.execute('''
        SELECT COUNT(*) as count FROM anomalies WHERE timestamp > ?
    ''', (one_hour_ago,))
    anomalies_last_hour = cursor.fetchone()['count']

    # Anomalies by severity (last 24 hours)
    one_day_ago = (datetime.utcnow() - timedelta(days=1)).isoformat()
    cursor = db.execute('''
        SELECT severity, COUNT(*) as count
        FROM anomalies
        WHERE timestamp > ?
        GROUP BY severity
    ''', (one_day_ago,))
    anomalies_by_severity = {row['severity']: row['count'] for row in cursor.fetchall()}

    # Sensor types summary
    cursor = db.execute('''
        SELECT sensor_type, COUNT(*) as count, SUM(reading_count) as total_readings
        FROM sensor_health
        GROUP BY sensor_type
    ''')
    sensor_types = [dict_from_row(row) for row in cursor.fetchall()]

    return jsonify({
        'total_sensors': total_sensors,
        'active_sensors': active_sensors,
        'readings_last_hour': readings_last_hour,
        'anomalies_last_hour': anomalies_last_hour,
        'anomalies_by_severity': anomalies_by_severity,
        'sensor_types': sensor_types,
        'timestamp': datetime.utcnow().isoformat()
    })


@app.route('/api/chart/timeseries')
def get_timeseries_data():
    """Get time series data for charting."""
    db = get_db()

    sensor_id = request.args.get('sensor_id')
    minutes = int(request.args.get('minutes', 30))

    if not sensor_id:
        return jsonify({'error': 'sensor_id is required'}), 400

    since = (datetime.utcnow() - timedelta(minutes=minutes)).isoformat()

    cursor = db.execute('''
        SELECT timestamp, value, quality
        FROM raw_readings
        WHERE sensor_id = ? AND timestamp > ? AND value IS NOT NULL
        ORDER BY timestamp ASC
    ''', (sensor_id, since))

    data = [dict_from_row(row) for row in cursor.fetchall()]

    # Also get anomalies for this period
    cursor = db.execute('''
        SELECT timestamp, value, anomaly_type, severity
        FROM anomalies
        WHERE sensor_id = ? AND timestamp > ?
        ORDER BY timestamp ASC
    ''', (sensor_id, since))

    anomalies = [dict_from_row(row) for row in cursor.fetchall()]

    return jsonify({
        'sensor_id': sensor_id,
        'data': data,
        'anomalies': anomalies
    })


@app.route('/api/chart/metrics')
def get_metrics_chart_data():
    """Get windowed metrics for charting."""
    db = get_db()

    sensor_id = request.args.get('sensor_id')
    window_type = request.args.get('window_type', 'tumbling_1min')
    minutes = int(request.args.get('minutes', 60))

    if not sensor_id:
        return jsonify({'error': 'sensor_id is required'}), 400

    since = (datetime.utcnow() - timedelta(minutes=minutes)).isoformat()

    cursor = db.execute('''
        SELECT window_start, window_end, count, min_value, max_value, avg_value, stddev_value
        FROM windowed_metrics
        WHERE sensor_id = ? AND window_type = ? AND window_start > ?
        ORDER BY window_start ASC
    ''', (sensor_id, window_type, since))

    data = [dict_from_row(row) for row in cursor.fetchall()]

    return jsonify({
        'sensor_id': sensor_id,
        'window_type': window_type,
        'data': data
    })


@app.route('/api/health')
def health_check():
    """API health check endpoint."""
    try:
        db = get_db()
        db.execute('SELECT 1')
        db_status = 'connected'
    except Exception as e:
        db_status = f'error: {str(e)}'

    return jsonify({
        'status': 'ok',
        'database': db_status,
        'timestamp': datetime.utcnow().isoformat()
    })


# ============== Error Handlers ==============

@app.errorhandler(404)
def not_found(error):
    return jsonify({'error': 'Not found'}), 404


@app.errorhandler(500)
def server_error(error):
    return jsonify({'error': 'Internal server error'}), 500


# ============== Main ==============

if __name__ == '__main__':
    import argparse

    parser = argparse.ArgumentParser(description='SPDA Dashboard')
    parser.add_argument('--host', default='0.0.0.0', help='Host to bind to')
    parser.add_argument('--port', type=int, default=5000, help='Port to bind to')
    parser.add_argument('--db', default=str(DB_PATH), help='SQLite database path')
    parser.add_argument('--debug', action='store_true', help='Enable debug mode')

    args = parser.parse_args()
    DB_PATH = Path(args.db)

    print(f"Starting SPDA Dashboard...")
    print(f"Database: {DB_PATH}")
    print(f"Server: http://{args.host}:{args.port}")

    app.run(host=args.host, port=args.port, debug=args.debug)
