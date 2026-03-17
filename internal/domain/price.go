package domain

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

const ExchangeBinance = "binance"

type PriceSnapshot struct {
	Symbol           string  `json:"symbol"`
	Exchange         string  `json:"exchange"`
	Bid              float64 `json:"bid"`
	Ask              float64 `json:"ask"`
	MidPrice         float64 `json:"mid_price"`
	SpreadAbs        float64 `json:"spread_abs"`
	SpreadBps        float64 `json:"spread_bps"`
	ObservedAtUnixMS int64   `json:"observed_at_unix_ms"`
	ReceivedAtUnixMS int64   `json:"received_at_unix_ms"`
}

func (p PriceSnapshot) Validate() error {
	if p.Symbol == "" {
		return fmt.Errorf("symbol is required")
	}
	if p.Bid <= 0 || p.Ask <= 0 {
		return fmt.Errorf("bid and ask must be positive")
	}
	if p.Bid > p.Ask {
		return fmt.Errorf("bid cannot exceed ask")
	}
	return nil
}

func (p PriceSnapshot) Marshal() ([]byte, error) {
	return json.Marshal(p)
}

func UnmarshalPriceSnapshot(raw string) (PriceSnapshot, error) {
	var snapshot PriceSnapshot
	if err := json.Unmarshal([]byte(raw), &snapshot); err != nil {
		return PriceSnapshot{}, err
	}
	return snapshot, nil
}

func NormalizeSymbol(symbol string) string {
	return strings.ToLower(strings.TrimSpace(symbol))
}

func LastMessageAgeMS(lastReceivedUnixMS int64) int64 {
	if lastReceivedUnixMS == 0 {
		return -1
	}
	return time.Now().UnixMilli() - lastReceivedUnixMS
}
