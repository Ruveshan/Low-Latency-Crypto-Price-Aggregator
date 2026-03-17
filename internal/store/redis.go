package store

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/ruveshannaik/low-latency-crypto-price-aggregator/internal/domain"
)

type PriceStore struct {
	client *redis.Client
}

func NewPriceStore(client *redis.Client) *PriceStore {
	return &PriceStore{client: client}
}

func NewRedisClient(addr, password string, db int) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
		DB:       db,
	})
}

func (s *PriceStore) SaveSnapshot(ctx context.Context, snapshot domain.PriceSnapshot) error {
	payload, err := snapshot.Marshal()
	if err != nil {
		return fmt.Errorf("marshal snapshot: %w", err)
	}

	if err := s.client.Set(ctx, keyForSymbol(snapshot.Symbol), payload, 0).Err(); err != nil {
		return fmt.Errorf("save snapshot: %w", err)
	}

	return nil
}

func (s *PriceStore) GetSnapshot(ctx context.Context, symbol string) (domain.PriceSnapshot, error) {
	value, err := s.client.Get(ctx, keyForSymbol(symbol)).Result()
	if err != nil {
		return domain.PriceSnapshot{}, err
	}

	snapshot, err := domain.UnmarshalPriceSnapshot(value)
	if err != nil {
		return domain.PriceSnapshot{}, fmt.Errorf("unmarshal snapshot: %w", err)
	}
	return snapshot, nil
}

func (s *PriceStore) Ping(ctx context.Context) error {
	return s.client.Ping(ctx).Err()
}

func keyForSymbol(symbol string) string {
	return fmt.Sprintf("price:%s", domain.NormalizeSymbol(symbol))
}
