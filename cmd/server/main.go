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

	"network-map-backend/internal/api"
	"network-map-backend/internal/config"
	"network-map-backend/internal/integrations/homeassistant"
	"network-map-backend/internal/integrations/unifi"
	"network-map-backend/internal/store"
)

func main() {
	logger := log.New(os.Stdout, "", log.LstdFlags|log.LUTC)
	cfg, err := config.Load()
	if err != nil {
		logger.Fatalf("load configuration: %v", err)
	}
	data := store.New()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if cfg.UniFiURL != "" || cfg.UniFiUsername != "" || cfg.UniFiPassword != "" {
		client := unifi.NewWithTLS(cfg.UniFiURL, cfg.UniFiUsername, cfg.UniFiPassword, cfg.UniFiSite, data, logger, cfg.UniFiInsecureTLS)
		go client.Run(ctx, cfg.PollInterval)
	}
	if cfg.HAURL != "" || cfg.HAToken != "" {
		client := homeassistant.New(cfg.HAURL, cfg.HAToken, data, logger)
		go client.Run(ctx, cfg.HARefresh)
	}

	server := &http.Server{
		Addr:              cfg.HTTPAddress,
		Handler:           api.New(data, cfg.CORSOrigins).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		logger.Printf("HTTP API listening on %s", cfg.HTTPAddress)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Printf("HTTP server error: %v", err)
			stop()
		}
	}()

	<-ctx.Done()
	shutdownContext, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownContext); err != nil {
		logger.Printf("HTTP server shutdown error: %v", err)
	}
}
