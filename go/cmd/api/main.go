// Command api serves the fleet's live state and the dashboard page.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"pitwall/internal/api"
	"pitwall/internal/config"
)

func main() {
	ns := config.Namespace()
	addr := config.Env("LISTEN_ADDR", ":8090")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	store := api.NewStore(time.Now)
	feed, err := api.NewFeed(store, config.Brokers(), ns)
	if err != nil {
		log.Fatalf("kafka client: %v", err)
	}
	defer feed.Close()
	go feed.Run(ctx)

	srv := &http.Server{Addr: addr, Handler: api.NewHandler(store, ns)}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	log.Printf("api listening on %s, namespace %s", addr, ns)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("http server: %v", err)
	}
}
