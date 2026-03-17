package market

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/ruveshannaik/low-latency-crypto-price-aggregator/internal/config"
	"github.com/ruveshannaik/low-latency-crypto-price-aggregator/internal/domain"
	"github.com/ruveshannaik/low-latency-crypto-price-aggregator/internal/store"
)

type HealthTracker struct {
	lastMessageUnixMS atomic.Int64
	streamConnected   atomic.Bool
}

func (h *HealthTracker) MarkConnected() {
	h.streamConnected.Store(true)
}

func (h *HealthTracker) MarkDisconnected() {
	h.streamConnected.Store(false)
}

func (h *HealthTracker) MarkMessage(ts int64) {
	h.lastMessageUnixMS.Store(ts)
}

func (h *HealthTracker) LastMessageUnixMS() int64 {
	return h.lastMessageUnixMS.Load()
}

func (h *HealthTracker) StreamConnected() bool {
	return h.streamConnected.Load()
}

type BinanceStreamer struct {
	url     string
	store   *store.PriceStore
	health  *HealthTracker
	logger  *slog.Logger
	dialer  *websocket.Dialer
}

func NewBinanceStreamer(cfg config.Config, store *store.PriceStore, health *HealthTracker, logger *slog.Logger) *BinanceStreamer {
	return &BinanceStreamer{
		url:    config.StreamURL(cfg),
		store:  store,
		health: health,
		logger: logger,
		dialer: websocket.DefaultDialer,
	}
}

func (s *BinanceStreamer) Run(ctx context.Context) error {
	backoff := time.Second

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		if err := s.consume(ctx); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}

			s.logger.Error("binance stream failed", "error", err, "retry_in", backoff.String())
			s.health.MarkDisconnected()

			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}

			backoff = minDuration(backoff*2, 15*time.Second)
			continue
		}

		backoff = time.Second
	}
}

func (s *BinanceStreamer) consume(ctx context.Context) error {
	conn, _, err := s.dialer.DialContext(ctx, s.url, nil)
	if err != nil {
		return fmt.Errorf("dial websocket: %w", err)
	}
	defer conn.Close()

	done := make(chan struct{})
	defer close(done)

	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-done:
		}
	}()

	s.logger.Info("connected to binance websocket", "url", s.url)
	s.health.MarkConnected()

	for {
		if err := conn.SetReadDeadline(time.Now().Add(30 * time.Second)); err != nil {
			return fmt.Errorf("set read deadline: %w", err)
		}

		_, payload, err := conn.ReadMessage()
		if err != nil {
			return fmt.Errorf("read message: %w", err)
		}

		snapshot, err := decodeBookTicker(payload, time.Now().UnixMilli())
		if err != nil {
			s.logger.Warn("skip malformed bookTicker message", "error", err)
			continue
		}

		if err := s.store.SaveSnapshot(ctx, snapshot); err != nil {
			return fmt.Errorf("save snapshot: %w", err)
		}

		s.health.MarkMessage(snapshot.ReceivedAtUnixMS)
	}
}

type streamEnvelope struct {
	Stream string            `json:"stream"`
	Data   binanceBookTicker `json:"data"`
}

type binanceBookTicker struct {
	Symbol          string `json:"s"`
	UpdateID        int64  `json:"u"`
	BestBidPrice    string `json:"b"`
	BestBidQuantity string `json:"B"`
	BestAskPrice    string `json:"a"`
	BestAskQuantity string `json:"A"`
	EventTime       int64  `json:"E"`
}

func decodeBookTicker(payload []byte, receivedAtUnixMS int64) (domain.PriceSnapshot, error) {
	var envelope streamEnvelope
	if err := json.Unmarshal(payload, &envelope); err != nil {
		return domain.PriceSnapshot{}, fmt.Errorf("unmarshal envelope: %w", err)
	}

	bid, err := strconv.ParseFloat(envelope.Data.BestBidPrice, 64)
	if err != nil {
		return domain.PriceSnapshot{}, fmt.Errorf("parse bid: %w", err)
	}

	ask, err := strconv.ParseFloat(envelope.Data.BestAskPrice, 64)
	if err != nil {
		return domain.PriceSnapshot{}, fmt.Errorf("parse ask: %w", err)
	}

	mid := (bid + ask) / 2
	spreadAbs := ask - bid
	spreadBps := 0.0
	if mid > 0 {
		spreadBps = (spreadAbs / mid) * 10000
	}

	snapshot := domain.PriceSnapshot{
		Symbol:           domain.NormalizeSymbol(envelope.Data.Symbol),
		Exchange:         domain.ExchangeBinance,
		Bid:              bid,
		Ask:              ask,
		MidPrice:         mid,
		SpreadAbs:        spreadAbs,
		SpreadBps:        math.Round(spreadBps*1000) / 1000,
		ObservedAtUnixMS: envelope.Data.EventTime,
		ReceivedAtUnixMS: receivedAtUnixMS,
	}

	if snapshot.ObservedAtUnixMS == 0 {
		snapshot.ObservedAtUnixMS = receivedAtUnixMS
	}

	if err := snapshot.Validate(); err != nil {
		return domain.PriceSnapshot{}, err
	}

	return snapshot, nil
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
