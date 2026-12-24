package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/YJMQN/keepHealth-server/internal/api"
	"github.com/YJMQN/keepHealth-server/internal/config"
	"github.com/YJMQN/keepHealth-server/internal/hub"
	"github.com/YJMQN/keepHealth-server/internal/notify"
	"github.com/YJMQN/keepHealth-server/internal/store"
)

func main() {
	cfg := config.Load()
	st, err := store.OpenPostgres(cfg.DatabaseURL, cfg.DBMaxOpenConns, cfg.DBMaxIdleConns,
		cfg.DBConnMaxLifetime, cfg.DBConnectTimeout)
	if err != nil {
		log.Fatalf("open postgres store: %v", err)
	}
	defer func() {
		if err := st.Close(); err != nil {
			log.Printf("close postgres: %v", err)
		}
	}()

	h := hub.New()
	var n notify.Notifier = notify.LogNotifier{}
	if cfg.PushWebhook != "" {
		n = notify.MultiNotifier{Items: []notify.Notifier{
			notify.LogNotifier{},
			notify.NewWebhookNotifier(cfg.PushWebhook, cfg.PushToken),
		}}
	}
	srv := &http.Server{
		Addr:         cfg.ListenAddr(),
		Handler:      api.New(cfg, st, h, n).Routes(),
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
		IdleTimeout:  cfg.IdleTimeout,
	}

	go func() {
		log.Printf("keepHealth-server listening on %s (postgres=enabled, push=%t)", srv.Addr, cfg.PushWebhook != "")
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("listen: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("shutdown: %v", err)
	}
	log.Println("keepHealth-server stopped")
}
