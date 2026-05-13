package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Metrics struct {
	Timestamp    time.Time `json:"timestamp"`
	CPU          float64   `json:"cpu"`
	MemoryUsed   uint64    `json:"memoryUsed"`
	MemoryTotal  uint64    `json:"memoryTotal"`
	MemoryUsage  float64   `json:"memoryUsage"`
	NetRx        uint64    `json:"netRx"`
	NetTx        uint64    `json:"netTx"`
	DiskRead     uint64    `json:"diskRead"`
	DiskWrite    uint64    `json:"diskWrite"`
	GoMemory     uint64    `json:"goMemory"`
	GCCount      uint32    `json:"gcCount"`
	Goroutines   int       `json:"goroutines"`
}

var (
	metricsHistory []Metrics
	historyMutex   sync.RWMutex
	maxHistorySize = 300
	prevCPUTotal   uint64
	prevCPUIdle    uint64
	prevNetRx      uint64
	prevNetTx      uint64
	prevDiskRead   uint64
	prevDiskWrite  uint64
	prevTime       time.Time
)

func main() {
	go collectMetricsLoop()

	http.HandleFunc("/", serveIndex)
	http.HandleFunc("/metrics", serveMetrics)
	http.HandleFunc("/metrics/history", serveHistory)

	http.ListenAndServe(":8888", nil)
}

func serveIndex(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html")
	w.Write([]byte(indexHTML))
}

func serveMetrics(w http.ResponseWriter, r *http.Request) {
	historyMutex.RLock()
	defer historyMutex.RUnlock()

	if len(metricsHistory) == 0 {
		http.Error(w, "No metrics available", http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(metricsHistory[len(metricsHistory)-1])
}

func serveHistory(w http.ResponseWriter, r *http.Request) {
	historyMutex.RLock()
	defer historyMutex.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(metricsHistory)
}

func collectMetricsLoop() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		collectMetrics()
		<-ticker.C
	}
}

func collectMetrics() {
	var m Metrics
	m.Timestamp = time.Now()

	collectSystemMetrics(&m)
	collectGoMetrics(&m)

	historyMutex.Lock()
	defer historyMutex.Unlock()

	metricsHistory = append(metricsHistory, m)
	if len(metricsHistory) > maxHistorySize {
		metricsHistory = metricsHistory[1:]
	}
}

func collectSystemMetrics(m *Metrics) {
	if runtime.GOOS == "linux" {
		collectLinuxMetrics(m)
	} else if runtime.GOOS == "darwin" {
		collectDarwinMetrics(m)
	}
}

func collectGoMetrics(m *Metrics) {
	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)
	m.GoMemory = memStats.Alloc
	m.GCCount = memStats.NumGC
	m.Goroutines = runtime.NumGoroutine()
}

func collectLinuxMetrics(m *Metrics) {
	collectLinuxCPU(m)
	collectLinuxMemory(m)
	collectLinuxNetwork(m)
	collectLinuxDisk(m)
}

func collectLinuxCPU(m *Metrics) {
	data, err := os.ReadFile("/proc/stat")
	if err != nil {
		return
	}

	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "cpu ") {
			fields := strings.Fields(line)
			if len(fields) < 8 {
				continue
			}

			var total uint64
			for i := 1; i < 8; i++ {
				val, _ := strconv.ParseUint(fields[i], 10, 64)
				total += val
			}

			idle, _ := strconv.ParseUint(fields[4], 10, 64)

			if prevCPUTotal > 0 {
				totalDiff := total - prevCPUTotal
				idleDiff := idle - prevCPUIdle
				if totalDiff > 0 {
					m.CPU = float64(totalDiff-idleDiff) / float64(totalDiff) * 100
				}
			}

			prevCPUTotal = total
			prevCPUIdle = idle
			break
		}
	}
}

func collectLinuxMemory(m *Metrics) {
	data, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return
	}

	scanner := bufio.NewScanner(bytes.NewReader(data))
	var memTotal, memAvailable, buffers, cached uint64

	for scanner.Scan() {
		line := scanner.Text()
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}

		val, _ := strconv.ParseUint(fields[1], 10, 64)
		val *= 1024

		switch fields[0] {
		case "MemTotal:":
			memTotal = val
		case "MemAvailable:":
			memAvailable = val
		case "Buffers:":
			buffers = val
		case "Cached:":
			cached = val
		}
	}

	if memTotal > 0 {
		m.MemoryTotal = memTotal
		if memAvailable > 0 {
			m.MemoryUsed = memTotal - memAvailable
		} else {
			m.MemoryUsed = memTotal - (memAvailable + buffers + cached)
		}
		m.MemoryUsage = float64(m.MemoryUsed) / float64(memTotal) * 100
	}
}

func collectLinuxNetwork(m *Metrics) {
	data, err := os.ReadFile("/proc/net/dev")
	if err != nil {
		return
	}

	scanner := bufio.NewScanner(bytes.NewReader(data))
	var totalRx, totalTx uint64

	for scanner.Scan() {
		line := scanner.Text()
		if !strings.Contains(line, ":") {
			continue
		}

		fields := strings.Fields(line)
		if len(fields) < 10 {
			continue
		}

		if strings.HasPrefix(fields[0], "lo:") || strings.HasPrefix(fields[0], "docker") {
			continue
		}

		rx, _ := strconv.ParseUint(fields[1], 10, 64)
		tx, _ := strconv.ParseUint(fields[9], 10, 64)
		totalRx += rx
		totalTx += tx
	}

	now := time.Now()
	if !prevTime.IsZero() {
		diff := now.Sub(prevTime).Seconds()
		if diff > 0 {
			if totalRx < prevNetRx || totalTx < prevNetTx {
				prevNetRx = totalRx
				prevNetTx = totalTx
				m.NetRx = 0
				m.NetTx = 0
			} else {
				m.NetRx = uint64(float64(totalRx-prevNetRx) / diff)
				m.NetTx = uint64(float64(totalTx-prevNetTx) / diff)
			}
		}
	}

	prevNetRx = totalRx
	prevNetTx = totalTx
	prevTime = now
}

func collectLinuxDisk(m *Metrics) {
	data, err := os.ReadFile("/proc/diskstats")
	if err != nil {
		return
	}

	scanner := bufio.NewScanner(bytes.NewReader(data))
	var totalRead, totalWrite uint64

	for scanner.Scan() {
		line := scanner.Text()
		fields := strings.Fields(line)
		if len(fields) < 14 {
			continue
		}

		deviceName := fields[2]
		if strings.HasPrefix(deviceName, "loop") || strings.HasPrefix(deviceName, "ram") {
			continue
		}

		readSectors, _ := strconv.ParseUint(fields[5], 10, 64)
		writeSectors, _ := strconv.ParseUint(fields[9], 10, 64)
		totalRead += readSectors * 512
		totalWrite += writeSectors * 512
	}

	if !prevTime.IsZero() {
		diff := time.Since(prevTime).Seconds()
		if diff > 0 {
			m.DiskRead = uint64(float64(totalRead-prevDiskRead) / diff)
			m.DiskWrite = uint64(float64(totalWrite-prevDiskWrite) / diff)
		}
	}

	prevDiskRead = totalRead
	prevDiskWrite = totalWrite
}

func collectDarwinMetrics(m *Metrics) {
	collectDarwinCPU(m)
	collectDarwinMemory(m)
	collectDarwinNetwork(m)
	collectDarwinDisk(m)
}

func runSysctl(names ...string) map[string]uint64 {
	result := make(map[string]uint64)
	args := append([]string{"-n"}, names...)
	cmd := exec.Command("sysctl", args...)
	output, err := cmd.Output()
	if err != nil {
		return result
	}

	lines := strings.Split(string(output), "\n")
	for i, line := range lines {
		if i >= len(names) {
			break
		}
		val, err := strconv.ParseUint(strings.TrimSpace(line), 10, 64)
		if err == nil {
			result[names[i]] = val
		}
	}
	return result
}

func collectDarwinCPU(m *Metrics) {
	cmd := exec.Command("ps", "-A", "-o", "%cpu")
	output, err := cmd.Output()
	if err != nil {
		return
	}

	var totalCPU float64
	count := 0
	scanner := bufio.NewScanner(bytes.NewReader(output))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "%CPU" || line == "" {
			continue
		}
		val, err := strconv.ParseFloat(line, 64)
		if err == nil {
			totalCPU += val
			count++
		}
	}

	if count > 0 {
		m.CPU = totalCPU / float64(runtime.NumCPU())
	}
}

func collectDarwinMemory(m *Metrics) {
	cmd := exec.Command("vm_stat")
	output, err := cmd.Output()
	if err != nil {
		return
	}

	lines := strings.Split(string(output), "\n")
	var pageSize, activePages, inactivePages uint64

	for _, line := range lines {
		trimmedLine := strings.TrimSpace(line)
		if strings.Contains(trimmedLine, "page size of") {
			parts := strings.Fields(trimmedLine)
			for i, part := range parts {
				if part == "page" && i > 0 {
					val, _ := strconv.ParseUint(strings.Trim(parts[i-1], "."), 10, 64)
					pageSize = val
					break
				}
			}
		}

		if strings.Contains(trimmedLine, "Pages active:") {
			parts := strings.Fields(trimmedLine)
			if len(parts) >= 3 {
				val, _ := strconv.ParseUint(strings.Trim(parts[2], "."), 10, 64)
				activePages = val
			}
		}
		if strings.Contains(trimmedLine, "Pages inactive:") {
			parts := strings.Fields(trimmedLine)
			if len(parts) >= 3 {
				val, _ := strconv.ParseUint(strings.Trim(parts[2], "."), 10, 64)
				inactivePages = val
			}
		}
	}

	if pageSize == 0 {
		pageSize = 16384
	}

	vals := runSysctl("hw.memsize")
	memTotal := vals["hw.memsize"]

	if memTotal > 0 {
		m.MemoryTotal = memTotal
		memUsed := (activePages + inactivePages) * pageSize
		m.MemoryUsed = memUsed
		m.MemoryUsage = float64(memUsed) / float64(memTotal) * 100
	}
}

func collectDarwinNetwork(m *Metrics) {
	cmd := exec.Command("netstat", "-ib")
	output, err := cmd.Output()
	if err != nil {
		return
	}

	var totalRx, totalTx uint64
	scanner := bufio.NewScanner(bytes.NewReader(output))
	for scanner.Scan() {
		line := scanner.Text()
		if strings.Contains(line, "Name") || strings.Contains(line, "lo0") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 7 {
			continue
		}

		rx, _ := strconv.ParseUint(fields[6], 10, 64)
		tx, _ := strconv.ParseUint(fields[9], 10, 64)
		totalRx += rx
		totalTx += tx
	}

	now := time.Now()
	if !prevTime.IsZero() {
		diff := now.Sub(prevTime).Seconds()
		if diff > 0 {
			if totalRx < prevNetRx || totalTx < prevNetTx {
				prevNetRx = totalRx
				prevNetTx = totalTx
				m.NetRx = 0
				m.NetTx = 0
			} else {
				m.NetRx = uint64(float64(totalRx-prevNetRx) / diff)
				m.NetTx = uint64(float64(totalTx-prevNetTx) / diff)
			}
		}
	}

	prevNetRx = totalRx
	prevNetTx = totalTx
	prevTime = now
}

func collectDarwinDisk(m *Metrics) {
	cmd := exec.Command("iostat", "-d", "-K", "-n", "8")
	output, err := cmd.Output()
	if err != nil {
		return
	}

	scanner := bufio.NewScanner(bytes.NewReader(output))
	lineCount := 0
	var totalRead, totalWrite uint64

	for scanner.Scan() {
		line := scanner.Text()
		lineCount++
		if lineCount < 3 {
			continue
		}

		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}

		rKBps, _ := strconv.ParseFloat(fields[1], 64)
		wKBps, _ := strconv.ParseFloat(fields[2], 64)
		totalRead += uint64(rKBps * 1024)
		totalWrite += uint64(wKBps * 1024)
	}

	m.DiskRead = totalRead
	m.DiskWrite = totalWrite
}

const indexHTML = `<!DOCTYPE html>
<html lang="zh-CN">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>系统资源监控仪表盘</title>
    <style>
        * {
            margin: 0;
            padding: 0;
            box-sizing: border-box;
        }

        body {
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
            background: linear-gradient(135deg, #1a1a2e 0%, #16213e 100%);
            min-height: 100vh;
            color: #fff;
            padding: 20px;
        }

        .container {
            max-width: 1400px;
            margin: 0 auto;
        }

        h1 {
            text-align: center;
            margin-bottom: 30px;
            font-size: 2.5em;
            background: linear-gradient(90deg, #00d4ff, #7c3aed);
            -webkit-background-clip: text;
            -webkit-text-fill-color: transparent;
            background-clip: text;
        }

        .cards {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
            gap: 20px;
            margin-bottom: 30px;
        }

        .card {
            background: rgba(255, 255, 255, 0.1);
            backdrop-filter: blur(10px);
            border-radius: 15px;
            padding: 20px;
            border: 1px solid rgba(255, 255, 255, 0.2);
            transition: transform 0.3s, box-shadow 0.3s;
        }

        .card:hover {
            transform: translateY(-5px);
            box-shadow: 0 10px 40px rgba(0, 212, 255, 0.2);
        }

        .card-label {
            font-size: 0.9em;
            color: #a0a0a0;
            margin-bottom: 10px;
        }

        .card-value {
            font-size: 2.5em;
            font-weight: bold;
        }

        .card-unit {
            font-size: 0.5em;
            color: #a0a0a0;
        }

        .charts {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(400px, 1fr));
            gap: 20px;
        }

        .chart-container {
            background: rgba(255, 255, 255, 0.1);
            backdrop-filter: blur(10px);
            border-radius: 15px;
            padding: 20px;
            border: 1px solid rgba(255, 255, 255, 0.2);
        }

        .chart-title {
            font-size: 1.2em;
            margin-bottom: 15px;
            color: #00d4ff;
        }

        canvas {
            width: 100%;
            height: 200px;
        }

        .go-info {
            margin-top: 30px;
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(150px, 1fr));
            gap: 15px;
        }

        .go-card {
            background: rgba(124, 58, 237, 0.2);
            border-radius: 10px;
            padding: 15px;
            text-align: center;
            border: 1px solid rgba(124, 58, 237, 0.3);
        }

        .go-label {
            font-size: 0.8em;
            color: #a78bfa;
            margin-bottom: 5px;
        }

        .go-value {
            font-size: 1.5em;
            font-weight: bold;
            color: #a78bfa;
        }

        @media (max-width: 768px) {
            .charts {
                grid-template-columns: 1fr;
            }
            
            h1 {
                font-size: 1.8em;
            }
        }
    </style>
</head>
<body>
    <div class="container">
        <h1>系统资源实时监控</h1>
        
        <div class="cards">
            <div class="card">
                <div class="card-label">CPU 使用率</div>
                <div class="card-value" id="cpu-value">0<span class="card-unit">%</span></div>
            </div>
            <div class="card">
                <div class="card-label">内存使用率</div>
                <div class="card-value" id="memory-value">0<span class="card-unit">%</span></div>
            </div>
            <div class="card">
                <div class="card-label">网络下载</div>
                <div class="card-value" id="net-rx-value">0<span class="card-unit"> KB/s</span></div>
            </div>
            <div class="card">
                <div class="card-label">网络上传</div>
                <div class="card-value" id="net-tx-value">0<span class="card-unit"> KB/s</span></div>
            </div>
        </div>

        <div class="charts">
            <div class="chart-container">
                <div class="chart-title">CPU 使用率</div>
                <canvas id="cpu-chart"></canvas>
            </div>
            <div class="chart-container">
                <div class="chart-title">内存使用率</div>
                <canvas id="memory-chart"></canvas>
            </div>
            <div class="chart-container">
                <div class="chart-title">网络 IO 速率</div>
                <canvas id="network-chart"></canvas>
            </div>
        </div>

        <div class="go-info">
            <div class="go-card">
                <div class="go-label">Go 内存使用</div>
                <div class="go-value" id="go-memory">0 MB</div>
            </div>
            <div class="go-card">
                <div class="go-label">GC 次数</div>
                <div class="go-value" id="gc-count">0</div>
            </div>
            <div class="go-card">
                <div class="go-label">Goroutine 数</div>
                <div class="go-value" id="goroutine-count">0</div>
            </div>
        </div>
    </div>

    <script>
        const MAX_DATA_POINTS = 60;
        let writeIndex = -1;
        
        const cpuData = new Array(MAX_DATA_POINTS).fill(0);
        const memoryData = new Array(MAX_DATA_POINTS).fill(0);
        const netRxData = new Array(MAX_DATA_POINTS).fill(0);
        const netTxData = new Array(MAX_DATA_POINTS).fill(0);

        function getCircularData(data, idx) {
            const start = (writeIndex + 1) % MAX_DATA_POINTS;
            return data[(start + idx) % MAX_DATA_POINTS];
        }

        function createChart(canvasId, datasets) {
            const canvas = document.getElementById(canvasId);
            const ctx = canvas.getContext('2d');
            
            function resize() {
                const rect = canvas.getBoundingClientRect();
                canvas.width = rect.width * window.devicePixelRatio;
                canvas.height = rect.height * window.devicePixelRatio;
                ctx.scale(window.devicePixelRatio, window.devicePixelRatio);
            }
            
            resize();
            window.addEventListener('resize', resize);

            return function draw() {
                const width = canvas.width / window.devicePixelRatio;
                const height = canvas.height / window.devicePixelRatio;
                
                ctx.clearRect(0, 0, width, height);
                
                ctx.strokeStyle = 'rgba(255, 255, 255, 0.1)';
                ctx.lineWidth = 1;
                
                for (let i = 0; i <= 4; i++) {
                    const y = (height / 4) * i;
                    ctx.beginPath();
                    ctx.moveTo(0, y);
                    ctx.lineTo(width, y);
                    ctx.stroke();
                }

                datasets.forEach((dataset, index) => {
                    const data = dataset.data;
                    const color = dataset.color;
                    const maxVal = dataset.max || 100;
                    
                    ctx.strokeStyle = color;
                    ctx.lineWidth = 2;
                    ctx.beginPath();
                    
                    const stepX = width / (MAX_DATA_POINTS - 1);
                    
                    for (let i = 0; i < MAX_DATA_POINTS; i++) {
                        const x = i * stepX;
                        const value = writeIndex >= 0 ? getCircularData(data, i) : 0;
                        const y = height - (value / maxVal) * height * 0.9;
                        
                        if (i === 0) {
                            ctx.moveTo(x, y);
                        } else {
                            ctx.lineTo(x, y);
                        }
                    }
                    ctx.stroke();

                    const gradient = ctx.createLinearGradient(0, 0, 0, height);
                    gradient.addColorStop(0, color.replace(')', ', 0.3)').replace('rgb', 'rgba'));
                    gradient.addColorStop(1, color.replace(')', ', 0)').replace('rgb', 'rgba'));
                    
                    ctx.fillStyle = gradient;
                    ctx.beginPath();
                    for (let i = 0; i < MAX_DATA_POINTS; i++) {
                        const x = i * stepX;
                        const value = writeIndex >= 0 ? getCircularData(data, i) : 0;
                        const y = height - (value / maxVal) * height * 0.9;
                        
                        if (i === 0) {
                            ctx.moveTo(x, y);
                        } else {
                            ctx.lineTo(x, y);
                        }
                    }
                    ctx.lineTo(width, height);
                    ctx.lineTo(0, height);
                    ctx.closePath();
                    ctx.fill();
                });
            };
        }

        const drawCPUChart = createChart('cpu-chart', [{
            data: cpuData,
            color: 'rgb(0, 212, 255)',
            max: 100
        }]);

        const drawMemoryChart = createChart('memory-chart', [{
            data: memoryData,
            color: 'rgb(124, 58, 237)',
            max: 100
        }]);

        const drawNetworkChart = createChart('network-chart', [
            {
                data: netRxData,
                color: 'rgb(34, 197, 94)',
                max: 10000
            },
            {
                data: netTxData,
                color: 'rgb(249, 115, 22)',
                max: 10000
            }
        ]);

        function formatBytes(bytes) {
            if (bytes < 1024) return bytes + ' B';
            if (bytes < 1024 * 1024) return (bytes / 1024).toFixed(1) + ' KB';
            return (bytes / (1024 * 1024)).toFixed(1) + ' MB';
        }

        function updateData() {
            fetch('/metrics')
                .then(response => response.json())
                .then(metrics => {
                    writeIndex = (writeIndex + 1) % MAX_DATA_POINTS;
                    
                    cpuData[writeIndex] = Math.min(100, Math.max(0, metrics.cpu));
                    memoryData[writeIndex] = Math.min(100, Math.max(0, metrics.memoryUsage));
                    netRxData[writeIndex] = metrics.netRx / 1024;
                    netTxData[writeIndex] = metrics.netTx / 1024;

                    document.getElementById('cpu-value').innerHTML = 
                        metrics.cpu.toFixed(1) + '<span class="card-unit">%</span>';
                    document.getElementById('memory-value').innerHTML = 
                        metrics.memoryUsage.toFixed(1) + '<span class="card-unit">%</span>';
                    document.getElementById('net-rx-value').innerHTML = 
                        (metrics.netRx / 1024).toFixed(1) + '<span class="card-unit"> KB/s</span>';
                    document.getElementById('net-tx-value').innerHTML = 
                        (metrics.netTx / 1024).toFixed(1) + '<span class="card-unit"> KB/s</span>';
                    
                    document.getElementById('go-memory').textContent = 
                        (metrics.goMemory / (1024 * 1024)).toFixed(2) + ' MB';
                    document.getElementById('gc-count').textContent = metrics.gcCount;
                    document.getElementById('goroutine-count').textContent = metrics.goroutines;

                    drawCPUChart();
                    drawMemoryChart();
                    drawNetworkChart();
                })
                .catch(error => console.error('Error fetching metrics:', error));
        }

        updateData();
        setInterval(updateData, 1000);
    </script>
</body>
</html>`

