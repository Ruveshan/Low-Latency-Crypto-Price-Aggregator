package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/joho/godotenv"
	"google.golang.org/grpc"

	priceaggregatorv1 "github.com/ruveshannaik/low-latency-crypto-price-aggregator/gen/proto/priceaggregator/v1"
	"github.com/ruveshannaik/low-latency-crypto-price-aggregator/internal/config"
	"github.com/ruveshannaik/low-latency-crypto-price-aggregator/internal/grpcserver"
	"github.com/ruveshannaik/low-latency-crypto-price-aggregator/internal/market"
	"github.com/ruveshannaik/low-latency-crypto-price-aggregator/internal/store"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	_ = godotenv.Load()

	cfg, err := config.Load()
	if err != nil {
		logger.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	redisClient := store.NewRedisClient(cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB)
	defer redisClient.Close()

	priceStore := store.NewPriceStore(redisClient)
	healthTracker := &market.HealthTracker{}
	streamer := market.NewBinanceStreamer(cfg, priceStore, healthTracker, logger)

	go func() {
		if err := streamer.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("streamer stopped", "error", err)
			stop()
		}
	}()

	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		logger.Error("failed to listen", "addr", cfg.GRPCAddr, "error", err)
		os.Exit(1)
	}

	grpcSrv := grpc.NewServer()
	priceaggregatorv1.RegisterPriceAggregatorServiceServer(grpcSrv, grpcserver.New(priceStore, healthTracker))

	go func() {
		logger.Info("grpc server listening", "addr", cfg.GRPCAddr)
		if err := grpcSrv.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			logger.Error("grpc server failed", "error", err)
			stop()
		}
	}()

	<-ctx.Done()
	logger.Info("shutdown signal received")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownWait)
	defer cancel()

	done := make(chan struct{})
	go func() {
		grpcSrv.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
	case <-shutdownCtx.Done():
		grpcSrv.Stop()
	}
}
