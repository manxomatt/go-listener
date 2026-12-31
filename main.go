package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

type Metrics struct {
	RequestsReceived uint64
	PointsQueued     uint64
	PointsProcessed  uint64
	QueueDropped     uint64
}

func main() {
	if err := runEntrypoint(); err != nil {
		log.Fatalf("[FATAL] %v", err)
	}
}

func runConsole() error {
	stopCh := make(chan struct{})
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigChan
		close(stopCh)
	}()
	return runServer(stopCh)
}

func runServer(stopCh <-chan struct{}) error {
	cfg := LoadConfig()

	dsn := fmt.Sprintf("%s:%s@tcp(%s:%s)/%s?charset=utf8mb4&parseTime=false&interpolateParams=true&timeout=5s&readTimeout=10s&writeTimeout=10s&sql_mode=%%27%%27",
		cfg.DBUser, cfg.DBPass, cfg.DBHost, cfg.DBPort, cfg.DBName)

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return fmt.Errorf("failed to open MySQL connection: %w", err)
	}
	defer db.Close()

	db.SetMaxOpenConns(cfg.DBMaxOpenConns)
	db.SetMaxIdleConns(cfg.DBMaxIdleConns)
	db.SetConnMaxLifetime(15 * time.Minute)

	if err := db.Ping(); err != nil {
		log.Printf("[WARN] Initial MySQL ping warning (will retry on requests): %v", err)
	} else {
		log.Printf("[INFO] Connected to MySQL %s:%s/%s", cfg.DBHost, cfg.DBPort, cfg.DBName)
	}

	processor := NewProcessor(db, cfg)
	defer processor.Close()

	notifier := NewNotifier(db, cfg)
	eventEngine := NewEventEngine(db, cfg, processor, notifier)
	processor.SetEventEngine(eventEngine)
	serviceHandler := NewServiceHandler(db, cfg, notifier, eventEngine)

	schedCtx, schedCancel := context.WithCancel(context.Background())
	serviceHandler.SetBaseContext(schedCtx)
	serviceHandler.StartScheduler(schedCtx)

	batchQueue := make(chan []RawLocPayload, cfg.QueueSize)
	overflowSem := make(chan struct{}, cfg.WorkerConcurrency*2)
	var metrics Metrics
	var wg sync.WaitGroup

	// Start worker pool
	for i := 0; i < cfg.WorkerConcurrency; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for batch := range batchQueue {
				batchCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				processor.ProcessBatch(batchCtx, batch)
				cancel()
				atomic.AddUint64(&metrics.PointsProcessed, uint64(len(batch)))
			}
		}(i)
	}

	listenerHandler := func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		body, err := io.ReadAll(io.LimitReader(r.Body, 16*1024*1024))
		_ = r.Body.Close()

		// Immediately reply "OK" with Content-Length: 2 just like listener.php
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Content-Length", "2")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}

		if err != nil {
			log.Printf("[WARN] Failed to read request body from %s: %v", r.RemoteAddr, err)
			return
		}
		if len(body) == 0 {
			return
		}

		var batch []RawLocPayload
		if err := json.Unmarshal(body, &batch); err != nil {
			log.Printf("[WARN] Invalid JSON payload: %v", err)
			return
		}
		if len(batch) == 0 {
			return
		}

		atomic.AddUint64(&metrics.RequestsReceived, 1)
		atomic.AddUint64(&metrics.PointsQueued, uint64(len(batch)))

		select {
		case batchQueue <- batch:
		default:
			// Fallback if queue is full: bounded overflow goroutines so DB is not flooded
			atomic.AddUint64(&metrics.QueueDropped, 1)
			select {
			case overflowSem <- struct{}{}:
				go func(b []RawLocPayload) {
					defer func() { <-overflowSem }()
					batchCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
					processor.ProcessBatch(batchCtx, b)
					cancel()
					atomic.AddUint64(&metrics.PointsProcessed, uint64(len(b)))
				}(batch)
			default:
				log.Printf("[WARN] Queue and overflow full, dropping batch of %d points", len(batch))
			}
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", listenerHandler)
	mux.HandleFunc("/listener", listenerHandler)
	mux.HandleFunc("/listener.php", listenerHandler)
	mux.HandleFunc("/listener_mod.php", listenerHandler)
	mux.HandleFunc("/server/http/listener.php", listenerHandler)
	mux.HandleFunc("/server/http/listener_mod.php", listenerHandler)

	// s_service.php replacement endpoints
	mux.Handle("/service", serviceHandler)
	mux.Handle("/s_service.php", serviceHandler)
	mux.Handle("/server/s_service.php", serviceHandler)

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		pingCtx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		dbErr := db.PingContext(pingCtx)
		status := "ok"
		if dbErr != nil {
			status = "degraded: " + dbErr.Error()
		}
		dbStats := db.Stats()
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status":            status,
			"goroutines":        runtime.NumGoroutine(),
			"queue_length":      len(batchQueue),
			"requests_received": atomic.LoadUint64(&metrics.RequestsReceived),
			"points_queued":     atomic.LoadUint64(&metrics.PointsQueued),
			"points_processed":  atomic.LoadUint64(&metrics.PointsProcessed),
			"queue_overflow":    atomic.LoadUint64(&metrics.QueueDropped),
			"timezone":          cfg.Timezone,
			"trace_imeis":       cfg.TraceIMEIs,
			"use_native_events": cfg.UseNativeEvents,
			"processor_stats":   processor.StatsSnapshot(),
			"event_stats":       eventEngine.StatsSnapshot(),
			"service_stats":     serviceHandler.StatsSnapshot(),
			"db_stats": map[string]interface{}{
				"open_connections": dbStats.OpenConnections,
				"in_use":           dbStats.InUse,
				"idle":             dbStats.Idle,
				"wait_count":       dbStats.WaitCount,
				"wait_duration_ms": dbStats.WaitDuration.Milliseconds(),
			},
		})
	})

	srv := &http.Server{
		Addr:         cfg.ListenAddr,
		Handler:      mux,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("[INFO] Go GPS Listener listening on %s (timezone=%s, workers=%d, new_table_structure=%v, rollover_fix=%v, native_events=%v, service_scheduler=%v, trace_imeis=%q)",
			cfg.ListenAddr, cfg.Timezone, cfg.WorkerConcurrency, cfg.NewTableStructure, cfg.Enable1024WeekRollover, cfg.UseNativeEvents, cfg.EnableServiceScheduler, cfg.TraceIMEIs)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- fmt.Errorf("HTTP server error: %w", err)
		}
	}()

	var serveErr error
	select {
	case <-stopCh:
	case serveErr = <-errCh:
		log.Printf("[ERROR] %v", serveErr)
	}
	log.Println("[INFO] Shutting down HTTP server, scheduler, and draining GPS queue...")

	schedCancel()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)

	close(batchQueue)
	wg.Wait()
	serviceHandler.Wait()
	log.Println("[INFO] All queued GPS locations and service jobs finished. Goodbye!")
	return serveErr
}
