package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultGRPCAddr     = ":50051"
	defaultRedisAddr    = "localhost:6379"
	defaultRedisDB      = 0
	defaultBinanceWSURL = "wss://stream.binance.com:9443/stream"
	defaultSymbols      = "btcusdt,ethusdt,solusdt"
	defaultShutdownWait = 5 * time.Second
)

type Config struct {
	GRPCAddr     string
	RedisAddr    string
	RedisPassword string
	RedisDB      int
	BinanceWSURL string
	Symbols      []string
	ShutdownWait time.Duration
}

func Load() (Config, error) {
	cfg := Config{
		GRPCAddr:      getEnv("GRPC_ADDR", defaultGRPCAddr),
		RedisAddr:     getEnv("REDIS_ADDR", defaultRedisAddr),
		RedisPassword: os.Getenv("REDIS_PASSWORD"),
		BinanceWSURL:  getEnv("BINANCE_WS_URL", defaultBinanceWSURL),
		Symbols:       normalizeSymbols(getEnv("SYMBOLS", defaultSymbols)),
		ShutdownWait:  defaultShutdownWait,
	}

	redisDB, err := strconv.Atoi(getEnv("REDIS_DB", strconv.Itoa(defaultRedisDB)))
	if err != nil {
		return Config{}, fmt.Errorf("parse REDIS_DB: %w", err)
	}
	cfg.RedisDB = redisDB

	if shutdownRaw := os.Getenv("SHUTDOWN_WAIT"); shutdownRaw != "" {
		d, err := time.ParseDuration(shutdownRaw)
		if err != nil {
			return Config{}, fmt.Errorf("parse SHUTDOWN_WAIT: %w", err)
		}
		cfg.ShutdownWait = d
	}

	if len(cfg.Symbols) == 0 {
		return Config{}, fmt.Errorf("at least one symbol is required")
	}

	return cfg, nil
}

func StreamURL(cfg Config) string {
	streams := make([]string, 0, len(cfg.Symbols))
	for _, symbol := range cfg.Symbols {
		streams = append(streams, fmt.Sprintf("%s@bookTicker", symbol))
	}

	return fmt.Sprintf("%s?streams=%s", strings.TrimRight(cfg.BinanceWSURL, "/"), strings.Join(streams, "/"))
}

func getEnv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func normalizeSymbols(raw string) []string {
	parts := strings.Split(raw, ",")
	symbols := make([]string, 0, len(parts))
	for _, part := range parts {
		symbol := strings.ToLower(strings.TrimSpace(part))
		if symbol == "" {
			continue
		}
		symbols = append(symbols, symbol)
	}
	return symbols
}
