/**
 * SPDA Dashboard - Chart.js Visualizations
 */

// Configuration
const API_BASE = '';
const REFRESH_INTERVAL = 5000; // 5 seconds
const CHART_HISTORY_MINUTES = 30;

// State
let selectedSensor = null;
let realtimeChart = null;
let metricsChart = null;
let refreshTimer = null;

// ============== API Functions ==============

async function fetchApi(endpoint) {
    try {
        const response = await fetch(`${API_BASE}${endpoint}`);
        if (!response.ok) throw new Error(`HTTP ${response.status}`);
        return await response.json();
    } catch (error) {
        console.error(`API Error (${endpoint}):`, error);
        return null;
    }
}

// ============== Dashboard Summary ==============

async function updateSummary() {
    const data = await fetchApi('/api/summary');
    if (!data) return;

    document.getElementById('total-sensors').textContent = data.total_sensors || 0;
    document.getElementById('active-sensors').textContent = `${data.active_sensors || 0} active`;
    document.getElementById('readings-count').textContent = formatNumber(data.readings_last_hour || 0);
    document.getElementById('anomalies-count').textContent = data.anomalies_last_hour || 0;

    const critical = data.anomalies_by_severity?.CRITICAL || 0;
    document.getElementById('critical-count').textContent = `${critical} critical`;

    // Calculate data rate (readings per minute)
    const rate = Math.round((data.readings_last_hour || 0) / 60);
    document.getElementById('data-rate').textContent = formatNumber(rate);

    // Update timestamp
    document.getElementById('last-update').textContent =
        `Last update: ${new Date().toLocaleTimeString()}`;
}

// ============== Sensors List ==============

async function updateSensorsList() {
    const data = await fetchApi('/api/sensors');
    if (!data) {
        document.getElementById('sensor-list').innerHTML =
            '<div class="error">Failed to load sensors</div>';
        return;
    }

    const filter = document.getElementById('sensor-type-filter').value;
    let sensors = data.sensors || [];

    if (filter) {
        sensors = sensors.filter(s => s.sensor_type === filter);
    }

    const container = document.getElementById('sensor-list');

    if (sensors.length === 0) {
        container.innerHTML = '<div class="loading">No sensors found</div>';
        return;
    }

    container.innerHTML = sensors.map(sensor => {
        const isActive = isRecent(sensor.last_seen, 5);
        const isSelected = sensor.sensor_id === selectedSensor;

        return `
            <div class="sensor-item ${isSelected ? 'active' : ''}"
                 onclick="selectSensor('${sensor.sensor_id}')">
                <div class="sensor-info">
                    <h4>${sensor.sensor_id}</h4>
                    <span>${sensor.sensor_type} | ${sensor.reading_count || 0} readings</span>
                </div>
                <div class="sensor-status">
                    <span class="badge ${isActive ? 'badge-active' : 'badge-inactive'}">
                        ${isActive ? 'Active' : 'Inactive'}
                    </span>
                    <span style="font-size: 11px; color: #6b7280; margin-top: 4px;">
                        Q: ${((sensor.avg_quality || 0) * 100).toFixed(0)}%
                    </span>
                </div>
            </div>
        `;
    }).join('');

    // Update sensor select dropdown
    updateSensorDropdown(data.sensors);
}

function updateSensorDropdown(sensors) {
    const select = document.getElementById('chart-sensor-select');
    const currentValue = select.value;

    select.innerHTML = '<option value="">Select a sensor...</option>' +
        sensors.map(s => `<option value="${s.sensor_id}">${s.sensor_id} (${s.sensor_type})</option>`).join('');

    if (currentValue && sensors.find(s => s.sensor_id === currentValue)) {
        select.value = currentValue;
    }
}

function selectSensor(sensorId) {
    selectedSensor = sensorId;
    document.getElementById('chart-sensor-select').value = sensorId;
    updateSensorsList();
    updateRealtimeChart();
    updateMetricsChart();
}

// ============== Anomalies List ==============

async function updateAnomaliesList() {
    const severity = document.getElementById('severity-filter').value;
    let endpoint = '/api/anomalies?minutes=1440&limit=50';
    if (severity) endpoint += `&severity=${severity}`;

    const data = await fetchApi(endpoint);
    if (!data) {
        document.getElementById('anomaly-list').innerHTML =
            '<div class="error">Failed to load anomalies</div>';
        return;
    }

    const container = document.getElementById('anomaly-list');
    const anomalies = data.anomalies || [];

    if (anomalies.length === 0) {
        container.innerHTML = '<div class="loading">No anomalies detected</div>';
        return;
    }

    container.innerHTML = anomalies.map(a => `
        <div class="anomaly-item" onclick="selectSensor('${a.sensor_id}')">
            <div class="anomaly-info">
                <h4>${a.sensor_id}</h4>
                <span>${a.anomaly_type} | ${formatTimestamp(a.timestamp)}</span>
            </div>
            <span class="badge severity-${a.severity.toLowerCase()}">${a.severity}</span>
        </div>
    `).join('');
}

// ============== Real-time Chart ==============

function initRealtimeChart() {
    const ctx = document.getElementById('realtime-chart').getContext('2d');

    realtimeChart = new Chart(ctx, {
        type: 'line',
        data: {
            datasets: [{
                label: 'Value',
                data: [],
                borderColor: '#2563eb',
                backgroundColor: 'rgba(37, 99, 235, 0.1)',
                fill: true,
                tension: 0.3,
                pointRadius: 2
            }, {
                label: 'Anomalies',
                data: [],
                borderColor: '#dc2626',
                backgroundColor: '#dc2626',
                pointRadius: 6,
                pointStyle: 'triangle',
                showLine: false
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            interaction: {
                intersect: false,
                mode: 'index'
            },
            scales: {
                x: {
                    type: 'time',
                    time: {
                        unit: 'minute',
                        displayFormats: {
                            minute: 'HH:mm'
                        }
                    },
                    title: {
                        display: true,
                        text: 'Time'
                    }
                },
                y: {
                    title: {
                        display: true,
                        text: 'Value'
                    }
                }
            },
            plugins: {
                legend: {
                    display: true,
                    position: 'top'
                }
            }
        }
    });
}

async function updateRealtimeChart() {
    const sensorId = selectedSensor || document.getElementById('chart-sensor-select').value;
    if (!sensorId) return;

    const data = await fetchApi(`/api/chart/timeseries?sensor_id=${sensorId}&minutes=${CHART_HISTORY_MINUTES}`);
    if (!data) return;

    // Update chart data
    const readings = data.data || [];
    const anomalies = data.anomalies || [];

    realtimeChart.data.datasets[0].data = readings.map(r => ({
        x: new Date(r.timestamp),
        y: r.value
    }));

    realtimeChart.data.datasets[1].data = anomalies.map(a => ({
        x: new Date(a.timestamp),
        y: a.value
    }));

    realtimeChart.update('none');

    // Update metrics
    if (readings.length > 0) {
        const values = readings.map(r => r.value).filter(v => v !== null);
        document.getElementById('metric-min').textContent = Math.min(...values).toFixed(2);
        document.getElementById('metric-max').textContent = Math.max(...values).toFixed(2);
        document.getElementById('metric-avg').textContent = (values.reduce((a, b) => a + b, 0) / values.length).toFixed(2);
    }
}

// ============== Metrics Chart ==============

function initMetricsChart() {
    const ctx = document.getElementById('metrics-chart').getContext('2d');

    metricsChart = new Chart(ctx, {
        type: 'line',
        data: {
            datasets: [{
                label: 'Avg',
                data: [],
                borderColor: '#2563eb',
                backgroundColor: 'transparent',
                tension: 0.3
            }, {
                label: 'Min',
                data: [],
                borderColor: '#10b981',
                backgroundColor: 'transparent',
                borderDash: [5, 5],
                tension: 0.3
            }, {
                label: 'Max',
                data: [],
                borderColor: '#ef4444',
                backgroundColor: 'transparent',
                borderDash: [5, 5],
                tension: 0.3
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            interaction: {
                intersect: false,
                mode: 'index'
            },
            scales: {
                x: {
                    type: 'time',
                    time: {
                        unit: 'minute',
                        displayFormats: {
                            minute: 'HH:mm'
                        }
                    }
                },
                y: {
                    title: {
                        display: true,
                        text: 'Value'
                    }
                }
            },
            plugins: {
                legend: {
                    display: true,
                    position: 'top'
                }
            }
        }
    });
}

async function updateMetricsChart() {
    const sensorId = selectedSensor || document.getElementById('chart-sensor-select').value;
    if (!sensorId) return;

    const windowType = document.getElementById('window-type-select').value;
    const data = await fetchApi(`/api/chart/metrics?sensor_id=${sensorId}&window_type=${windowType}&minutes=60`);
    if (!data) return;

    const metrics = data.data || [];

    metricsChart.data.datasets[0].data = metrics.map(m => ({
        x: new Date(m.window_start),
        y: m.avg_value
    }));

    metricsChart.data.datasets[1].data = metrics.map(m => ({
        x: new Date(m.window_start),
        y: m.min_value
    }));

    metricsChart.data.datasets[2].data = metrics.map(m => ({
        x: new Date(m.window_start),
        y: m.max_value
    }));

    metricsChart.update('none');
}

// ============== Utility Functions ==============

function formatNumber(num) {
    if (num >= 1000000) return (num / 1000000).toFixed(1) + 'M';
    if (num >= 1000) return (num / 1000).toFixed(1) + 'K';
    return num.toString();
}

function formatTimestamp(ts) {
    if (!ts) return '--';
    const date = new Date(ts);
    const now = new Date();
    const diff = (now - date) / 1000;

    if (diff < 60) return 'Just now';
    if (diff < 3600) return `${Math.floor(diff / 60)}m ago`;
    if (diff < 86400) return `${Math.floor(diff / 3600)}h ago`;
    return date.toLocaleDateString();
}

function isRecent(ts, minutes) {
    if (!ts) return false;
    const date = new Date(ts);
    const now = new Date();
    return (now - date) < minutes * 60 * 1000;
}

// ============== Initialization ==============

async function refreshAll() {
    await Promise.all([
        updateSummary(),
        updateSensorsList(),
        updateAnomaliesList(),
        updateRealtimeChart(),
        updateMetricsChart()
    ]);
}

function startAutoRefresh() {
    if (refreshTimer) clearInterval(refreshTimer);
    refreshTimer = setInterval(refreshAll, REFRESH_INTERVAL);
}

// Event Listeners
document.addEventListener('DOMContentLoaded', () => {
    initRealtimeChart();
    initMetricsChart();
    refreshAll();
    startAutoRefresh();

    // Sensor dropdown change
    document.getElementById('chart-sensor-select').addEventListener('change', (e) => {
        selectedSensor = e.target.value;
        updateSensorsList();
        updateRealtimeChart();
        updateMetricsChart();
    });

    // Filter changes
    document.getElementById('sensor-type-filter').addEventListener('change', updateSensorsList);
    document.getElementById('severity-filter').addEventListener('change', updateAnomaliesList);
    document.getElementById('window-type-select').addEventListener('change', updateMetricsChart);
});
