# Pact Go Assignment

## Prerequisites

- Go 1.26+
- protoc
- protoc-gen-go
- protoc-gen-go-grpc
- Telegram API credentials

## Environment

```bash
export TELEGRAM_API_ID=123456
export TELEGRAM_API_HASH=your_api_hash
export TELEGRAM_PASSWORD=your_2fa_password
export GRPC_ADDR=:50051
export CREATE_QR_TIMEOUT=90s
export SUBSCRIBER_BUFFER=128
```

## Run

```bash
go mod tidy
make proto
make run
```

## grpcurl examples

```bash
grpcurl -plaintext localhost:50051 pact.telegram.v1.TelegramService/CreateSession
```

```bash
grpcurl -plaintext -d '{"session_id":"<SESSION_ID>","peer":"@durov","text":"hello"}' localhost:50051 pact.telegram.v1.TelegramService/SendMessage
```

```bash
grpcurl -plaintext -d '{"session_id":"<SESSION_ID>"}' localhost:50051 pact.telegram.v1.TelegramService/SubscribeMessages
```

```bash
grpcurl -plaintext -d '{"session_id":"<SESSION_ID>"}' localhost:50051 pact.telegram.v1.TelegramService/DeleteSession
```
