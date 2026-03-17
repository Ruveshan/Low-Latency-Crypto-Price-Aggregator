package grpcserver

import (
	"context"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	priceaggregatorv1 "github.com/ruveshannaik/low-latency-crypto-price-aggregator/gen/proto/priceaggregator/v1"
	"github.com/ruveshannaik/low-latency-crypto-price-aggregator/internal/domain"
	"github.com/ruveshannaik/low-latency-crypto-price-aggregator/internal/market"
	"github.com/ruveshannaik/low-latency-crypto-price-aggregator/internal/store"
)

type Server struct {
	priceaggregatorv1.UnimplementedPriceAggregatorServiceServer
	store  *store.PriceStore
	health *market.HealthTracker
}

func New(store *store.PriceStore, health *market.HealthTracker) *Server {
	return &Server{
		store:  store,
		health: health,
	}
}

func (s *Server) GetMidPrice(ctx context.Context, req *priceaggregatorv1.GetPriceRequest) (*priceaggregatorv1.MidPriceResponse, error) {
	snapshot, err := s.snapshotForSymbol(ctx, req.GetSymbol())
	if err != nil {
		return nil, err
	}

	return &priceaggregatorv1.MidPriceResponse{
		Symbol:           snapshot.Symbol,
		Exchange:         snapshot.Exchange,
		Bid:              snapshot.Bid,
		Ask:              snapshot.Ask,
		MidPrice:         snapshot.MidPrice,
		ObservedAtUnixMs: snapshot.ObservedAtUnixMS,
		ReceivedAtUnixMs: snapshot.ReceivedAtUnixMS,
	}, nil
}

func (s *Server) GetSpread(ctx context.Context, req *priceaggregatorv1.GetPriceRequest) (*priceaggregatorv1.SpreadResponse, error) {
	snapshot, err := s.snapshotForSymbol(ctx, req.GetSymbol())
	if err != nil {
		return nil, err
	}

	return &priceaggregatorv1.SpreadResponse{
		Symbol:           snapshot.Symbol,
		Exchange:         snapshot.Exchange,
		Bid:              snapshot.Bid,
		Ask:              snapshot.Ask,
		SpreadAbs:        snapshot.SpreadAbs,
		SpreadBps:        snapshot.SpreadBps,
		ObservedAtUnixMs: snapshot.ObservedAtUnixMS,
		ReceivedAtUnixMs: snapshot.ReceivedAtUnixMS,
	}, nil
}

func (s *Server) HealthCheck(ctx context.Context, _ *priceaggregatorv1.HealthCheckRequest) (*priceaggregatorv1.HealthCheckResponse, error) {
	redisOK := s.store.Ping(ctx) == nil
	streamOK := s.health.StreamConnected()
	lastAgeMS := domain.LastMessageAgeMS(s.health.LastMessageUnixMS())

	statusValue := "degraded"
	if redisOK && streamOK && lastAgeMS >= 0 && lastAgeMS < 10_000 {
		statusValue = "ok"
	}

	return &priceaggregatorv1.HealthCheckResponse{
		Status:           statusValue,
		RedisOk:          redisOK,
		BinanceStreamOk:  streamOK,
		LastMessageAgeMs: lastAgeMS,
	}, nil
}

func (s *Server) snapshotForSymbol(ctx context.Context, symbol string) (domain.PriceSnapshot, error) {
	normalized := domain.NormalizeSymbol(symbol)
	if normalized == "" {
		return domain.PriceSnapshot{}, status.Error(codes.InvalidArgument, "symbol is required")
	}

	snapshot, err := s.store.GetSnapshot(ctx, normalized)
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return domain.PriceSnapshot{}, status.Errorf(codes.NotFound, "price not available for symbol %s", normalized)
		}
		return domain.PriceSnapshot{}, status.Errorf(codes.Internal, "load snapshot for %s: %v", normalized, err)
	}

	if err := snapshot.Validate(); err != nil {
		return domain.PriceSnapshot{}, status.Errorf(codes.Internal, "invalid snapshot for %s: %v", normalized, err)
	}

	return snapshot, nil
}

func ExampleRequest(symbol string) string {
	return fmt.Sprintf(`grpcurl -plaintext -d '{"symbol":"%s"}' localhost:50051 priceaggregator.v1.PriceAggregatorService/GetMidPrice`, symbol)
}
