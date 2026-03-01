package grpc

import (
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	telegramv1 "pact-go-assignment/api/telegram/v1"
)

func NewServer(service telegramv1.TelegramServiceServer) *grpc.Server {
	server := grpc.NewServer()
	telegramv1.RegisterTelegramServiceServer(server, service)
	reflection.Register(server)
	return server
}
