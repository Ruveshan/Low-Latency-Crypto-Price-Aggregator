package market

import (
	"math"
	"testing"
)

func TestDecodeBookTicker(t *testing.T) {
	payload := []byte(`{
		"stream":"btcusdt@bookTicker",
		"data":{
			"u":123456,
			"s":"BTCUSDT",
			"b":"64000.10",
			"B":"1.2",
			"a":"64000.30",
			"A":"0.8",
			"E":1710000000123
		}
	}`)

	snapshot, err := decodeBookTicker(payload, 1710000000128)
	if err != nil {
		t.Fatalf("decodeBookTicker returned error: %v", err)
	}

	if snapshot.Symbol != "btcusdt" {
		t.Fatalf("expected symbol btcusdt, got %s", snapshot.Symbol)
	}

	if !closeEnough(snapshot.Bid, 64000.10) {
		t.Fatalf("expected bid 64000.10, got %f", snapshot.Bid)
	}

	if !closeEnough(snapshot.Ask, 64000.30) {
		t.Fatalf("expected ask 64000.30, got %f", snapshot.Ask)
	}

	if !closeEnough(snapshot.MidPrice, 64000.20) {
		t.Fatalf("expected mid 64000.20, got %f", snapshot.MidPrice)
	}

	if !closeEnough(snapshot.SpreadAbs, 0.20) {
		t.Fatalf("expected spread abs 0.20, got %f", snapshot.SpreadAbs)
	}

	if snapshot.ObservedAtUnixMS != 1710000000123 {
		t.Fatalf("expected observed timestamp 1710000000123, got %d", snapshot.ObservedAtUnixMS)
	}

	if snapshot.ReceivedAtUnixMS != 1710000000128 {
		t.Fatalf("expected received timestamp 1710000000128, got %d", snapshot.ReceivedAtUnixMS)
	}
}

func closeEnough(actual, expected float64) bool {
	return math.Abs(actual-expected) < 1e-9
}

func TestDecodeBookTickerRejectsCrossedBook(t *testing.T) {
	payload := []byte(`{
		"stream":"btcusdt@bookTicker",
		"data":{
			"u":123456,
			"s":"BTCUSDT",
			"b":"64000.40",
			"B":"1.2",
			"a":"64000.30",
			"A":"0.8",
			"E":1710000000123
		}
	}`)

	if _, err := decodeBookTicker(payload, 1710000000128); err == nil {
		t.Fatal("expected decodeBookTicker to reject crossed book")
	}
}
