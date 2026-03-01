PROTO_FILE := api/telegram/v1/telegram.proto

proto:
	protoc --proto_path=. --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative $(PROTO_FILE)

run:
	go run ./cmd/server

test:
	go test ./...
