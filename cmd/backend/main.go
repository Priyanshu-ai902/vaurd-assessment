package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"food-delivery-monitor/internal/api"
	"food-delivery-monitor/internal/events"
	"food-delivery-monitor/internal/orderstate"
	"food-delivery-monitor/internal/store"
	"food-delivery-monitor/internal/stream"

	"github.com/redis/go-redis/v9"
)

func main() {
	// Initialize structured logging
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	// Load Configurations
	port := getEnv("PORT", "8080")
	dbURL := getEnv("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable")
	redisURL := getEnv("REDIS_URL", "redis://localhost:6379")
	streamName := getEnv("STREAM_NAME", "order_events")
	groupName := getEnv("GROUP_NAME", "backend_monitors")

	concurrencyStr := getEnv("CONSUMER_CONCURRENCY", "3")
	concurrency, err := strconv.Atoi(concurrencyStr)
	if err != nil || concurrency < 1 {
		logger.Warn("Invalid CONSUMER_CONCURRENCY, defaulting to 3", "val", concurrencyStr)
		concurrency = 3
	}

	logger.Info("Starting food-delivery backend monitor service",
		"port", port,
		"stream", streamName,
		"group", groupName,
		"concurrency", concurrency,
	)

	// Context for background processes
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. Setup Database
	dbStore, err := store.NewStore(ctx, dbURL)
	if err != nil {
		logger.Error("Failed to initialize database store", "error", err)
		os.Exit(1)
	}
	defer dbStore.Close()

	// Run Database Migrations on Startup
	logger.Info("Running database migrations...")
	if err := dbStore.RunMigrations(ctx); err != nil {
		logger.Error("Database migration failed", "error", err)
		os.Exit(1)
	}
	logger.Info("Database migrations completed successfully")

	// 2. Setup Redis Client
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		logger.Error("Failed to parse Redis URL", "error", err)
		os.Exit(1)
	}
	redisClient := redis.NewClient(opts)
	defer redisClient.Close()

	// Ping Redis
	pingCtx, pingCancel := context.WithTimeout(ctx, 5*time.Second)
	defer pingCancel()
	if err := redisClient.Ping(pingCtx).Err(); err != nil {
		logger.Error("Failed to ping Redis", "error", err)
		os.Exit(1)
	}

	// 3. Setup HTTP API Server
	handler := api.NewHandler(dbStore, logger)
	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	httpServer := &http.Server{
		Addr:    ":" + port,
		Handler: mux,
	}

	// Start HTTP Server
	go func() {
		logger.Info("HTTP server listening", "port", port)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("HTTP server failed", "error", err)
			os.Exit(1)
		}
	}()

	// 4. Start Event Consumers
	var wg sync.WaitGroup
	eventHandler := makeEventHandler(dbStore, logger)

	hostname, err := os.Hostname()
	if err != nil {
		hostname = "backend-host"
	}

	for i := 0; i < concurrency; i++ {
		consumerName := fmt.Sprintf("%s-worker-%d", hostname, i)
		consumer := stream.NewConsumer(redisClient, streamName, groupName, consumerName, logger)

		// Ensure consumer group exists
		if err := consumer.EnsureGroup(ctx); err != nil {
			logger.Error("Failed to ensure consumer group exists", "consumer", consumerName, "error", err)
			os.Exit(1)
		}

		wg.Add(1)
		go func(c *stream.Consumer) {
			defer wg.Done()
			c.Start(ctx, eventHandler)
		}(consumer)
	}

	// 5. Handle Graceful Shutdown
	shutdownChan := make(chan os.Signal, 1)
	signal.Notify(shutdownChan, os.Interrupt, syscall.SIGTERM)

	sig := <-shutdownChan
	logger.Info("Shutdown signal received", "signal", sig.String())

	// Stop background consumer loops first
	cancel()

	// Wait for consumer workers to complete current message processing
	logger.Info("Waiting for consumer workers to exit...")
	wg.Wait()
	logger.Info("All consumer workers stopped")

	// Shutdown HTTP Server with a timeout
	shutdownCtx, httpCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer httpCancel()
	logger.Info("Shutting down HTTP server...")
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("HTTP server shutdown error", "error", err)
	} else {
		logger.Info("HTTP server stopped gracefully")
	}

	logger.Info("Service stopped completely")
}

// makeEventHandler returns a stream.Handler which calls the db store.
// It intercepts logical errors (e.g. invalid status transitions) so they can be ACKed
// instead of blocking the consumer group.
func makeEventHandler(db *store.Store, logger *slog.Logger) stream.Handler {
	return func(ctx context.Context, env *events.EventEnvelope) error {
		processed, err := db.ProcessEvent(ctx, env)
		if err != nil {
			// Check if the error is a status transition validation error
			if errors.Is(err, orderstate.ErrInvalidTransition) || strings.Contains(err.Error(), "invalid status transition") {
				logger.Warn("Rejected event: invalid status transition, skipping",
					"eventId", env.EventID,
					"type", env.Type,
					"error", err.Error(),
				)
				return nil // Return nil so message gets ACKed and consumer continues
			}

			// System/DB error - return error so message remains un-ACKed and will be retried
			logger.Error("System error processing event",
				"eventId", env.EventID,
				"type", env.Type,
				"error", err.Error(),
			)
			return err
		}

		if !processed {
			logger.Info("Ignored event: duplicate event ID", "eventId", env.EventID, "type", env.Type)
			return nil
		}

		logger.Info("Processed event successfully",
			"eventId", env.EventID,
			"type", env.Type,
		)
		return nil
	}
}

func getEnv(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}
