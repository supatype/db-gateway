package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/rs/zerolog/log"
	"github.com/supatype/db-gateway"
)

func main() {
	log.Logger = log.With().Timestamp().Logger()

	cfg, err := gateway.LoadConfigFromEnv()
	if err != nil {
		log.Fatal().Err(err).Msg("invalid gateway configuration")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Info().
		Str("session_listen", cfg.SessionListenAddress).
		Str("transaction_listen", cfg.TransactionListenAddress).
		Str("kafka_listen", cfg.KafkaListenAddress).
		Str("health_listen", cfg.HealthListenAddress).
		Bool("require_proxy_header", cfg.RequireProxyHeader).
		Dur("draining_time", cfg.DrainingTime).
		Msg("starting db-gateway")

	if err := gateway.Run(ctx, cfg); err != nil {
		log.Fatal().Err(err).Msg("db-gateway stopped with error")
	}
}
