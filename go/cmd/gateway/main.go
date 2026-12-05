// Command gateway accepts WebSocket connections from cars and writes their
// telemetry to Kafka. See package gateway for how it works.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"pitwall/internal/config"
	"pitwall/internal/gateway"
)

func main() {
	ns := config.Namespace()
	topic := config.TelemetryTopic(ns)
	addr := config.Env("LISTEN_ADDR", ":8080")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pub, err := gateway.NewKafkaPublisher(config.Brokers(), topic)
	if err != nil {
		log.Fatalf("kafka client: %v", err)
	}
	defer pub.Close()

	// Kafka may still be starting. Keep trying instead of crashing.
	for {
		pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := pub.Ping(pingCtx)
		cancel()
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return
		}
		log.Printf("waiting for kafka: %v", err)
		time.Sleep(2 * time.Second)
	}

	srv := &http.Server{Addr: addr, Handler: gateway.NewServer(pub)}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	log.Printf("gateway listening on %s, writing to topic %s", addr, topic)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("http server: %v", err)
	}
}
