// Command cassete runs the Cassete music server.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/cassete/cassete/server/internal/api"
	"github.com/cassete/cassete/server/internal/library"
	"github.com/cassete/cassete/server/internal/providers/demo"
	"github.com/cassete/cassete/server/internal/providers/tidal"
)

func main() {
	addr := flag.String("addr", envOr("CASSETE_ADDR", ":8080"), "listen address")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))

	lib := library.New(
		demo.New(),
		tidal.New(),
		// Future providers: gdrive.New(...)
	)

	srv := &http.Server{
		Addr:              *addr,
		Handler:           api.New(lib, log).Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Info("cassete server listening", "addr", *addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("server failed", "err", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
