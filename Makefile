APP_NAME := aggregator
PROTO_DIR := proto
PROTO_OUT := gen

.PHONY: proto run build tidy

proto:
	mkdir -p $(PROTO_OUT)
	protoc --go_out=$(PROTO_OUT) --go_opt=paths=source_relative \
		--go-grpc_out=$(PROTO_OUT) --go-grpc_opt=paths=source_relative \
		$(PROTO_DIR)/priceaggregator/v1/price_aggregator.proto

tidy:
	go mod tidy

build:
	go build -o bin/$(APP_NAME) ./cmd/server

run:
	go run ./cmd/server
