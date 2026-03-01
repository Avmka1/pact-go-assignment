package main

import (
	"context"
	"errors"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"pact-go-assignment/internal/config"
	"pact-go-assignment/internal/service"
	"pact-go-assignment/internal/session"
	"pact-go-assignment/internal/telegram"
	transportgrpc "pact-go-assignment/internal/transport/grpc"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	factory := telegram.NewFactory(cfg.TelegramAPIID, cfg.TelegramAPIHash, cfg.TelegramPassword, cfg.CreateQRTimeout)
	manager := session.NewManager(factory, nil)
	serviceImpl := service.NewTelegramService(manager, cfg.SubscriberBuffer)
	server := transportgrpc.NewServer(serviceImpl)

	listener, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		log.Fatalf("listen %s: %v", cfg.GRPCAddr, err)
	}
	defer listener.Close()

	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- server.Serve(listener)
	}()

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	select {
	case <-sigCtx.Done():
	case err := <-serveErrCh:
		if err != nil && !errors.Is(err, net.ErrClosed) {
			log.Fatalf("grpc serve: %v", err)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	_ = manager.Shutdown(shutdownCtx)
	server.GracefulStop()
}
