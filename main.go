package main

import (
	"context"
	"encoding/json"
	"log"
	"math"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

const (
	windowSize   = 50  // 
	zThreshold   = 2.0 // 
	minSamples   = 10  // 
	queueSize    = 10000
	redisLatest  = "latest_result"
	redisAnomaly = "anomaly_count"
)

type Metric struct {
	Timestamp int64   `json:"timestamp"`
	CPU       float64 `json:"cpu"`
	RPS       float64 `json:"rps"`
}

type Result struct {
	Metric
	RollingAvg float64 `json:"rolling_avg"`
	ZScore     float64 `json:"z_score"`
	Anomaly    bool    `json:"anomaly"`
}

var (
	eventsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "events_total", Help: "Всего принято событий",
	})
	anomaliesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "anomalies_total", Help: "Всего найдено аномалий",
	})
	rollingAvgGauge = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "rolling_avg_cpu", Help: "Скользящее среднее CPU",
	})
	droppedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "dropped_events_total", Help: "События, отброшенные из-за переполнения очереди",
	})
	requestDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "http_request_duration_seconds",
		Help:    "Время обработки HTTP-запроса",
		Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.5},
	})
)

type Window struct {
	data []float64
}

func (w *Window) stats() (mean, std float64) {
	n := float64(len(w.data))
	if n == 0 {
		return 0, 0
	}
	for _, v := range w.data {
		mean += v
	}
	mean /= n
	for _, v := range w.data {
		std += (v - mean) * (v - mean)
	}
	std = math.Sqrt(std / n)
	return mean, std
}

func (w *Window) add(v float64) {
	w.data = append(w.data, v)
	if len(w.data) > windowSize {
		w.data = w.data[1:]
	}
}

type Analyzer struct {
	in     chan Metric
	window Window
	rdb    *redis.Client

	mu     sync.RWMutex
	latest Result
}

func NewAnalyzer(rdb *redis.Client) *Analyzer {
	return &Analyzer{in: make(chan Metric, queueSize), rdb: rdb}
}

func (a *Analyzer) Run() {
	for m := range a.in {

		mean, std := a.window.stats()

		res := Result{Metric: m, RollingAvg: mean}
		if len(a.window.data) >= minSamples && std > 0 {
			res.ZScore = (m.CPU - mean) / std
			res.Anomaly = math.Abs(res.ZScore) > zThreshold
		}
		a.window.add(m.CPU)

		eventsTotal.Inc()
		rollingAvgGauge.Set(mean)
		if res.Anomaly {
			anomaliesTotal.Inc()
		}

		a.mu.Lock()
		a.latest = res
		a.mu.Unlock()

		a.saveToRedis(res)
	}
}

func (a *Analyzer) saveToRedis(res Result) {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	b, _ := json.Marshal(res)
	if err := a.rdb.Set(ctx, redisLatest, b, 0).Err(); err != nil {
		log.Printf("redis set error: %v", err)
		return
	}
	if res.Anomaly {
		a.rdb.Incr(ctx, redisAnomaly)
	}
}

func (a *Analyzer) handleIngest(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() { requestDuration.Observe(time.Since(start).Seconds()) }()

	if r.Method != http.MethodPost {
		http.Error(w, "use POST", http.StatusMethodNotAllowed)
		return
	}
	var m Metric
	if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	select {
	case a.in <- m:
		w.WriteHeader(http.StatusAccepted)
	default:
		droppedTotal.Inc()
		http.Error(w, "queue full", http.StatusServiceUnavailable)
	}
}

func (a *Analyzer) handleAnalyze(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() { requestDuration.Observe(time.Since(start).Seconds()) }()

	w.Header().Set("Content-Type", "application/json")

	ctx, cancel := context.WithTimeout(r.Context(), 200*time.Millisecond)
	defer cancel()
	if val, err := a.rdb.Get(ctx, redisLatest).Result(); err == nil {
		w.Header().Set("X-Cache", "redis")
		w.Write([]byte(val))
		return
	}

	a.mu.RLock()
	res := a.latest
	a.mu.RUnlock()
	w.Header().Set("X-Cache", "memory")
	json.NewEncoder(w).Encode(res)
}

func handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Write([]byte("ok"))
}

func getEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	rdb := redis.NewClient(&redis.Options{
		Addr: getEnv("REDIS_ADDR", "localhost:6379"),
	})

	an := NewAnalyzer(rdb)
	go an.Run()

	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", an.handleIngest)
	mux.HandleFunc("/analyze", an.handleAnalyze)
	mux.HandleFunc("/healthz", handleHealth)
	mux.Handle("/prom", promhttp.Handler())

	addr := ":" + getEnv("PORT", "8080")
	log.Printf("сервис запущен на %s", addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}