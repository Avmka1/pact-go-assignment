package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	GRPCAddr         string
	TelegramAPIID    int
	TelegramAPIHash  string
	TelegramPassword string
	CreateQRTimeout  time.Duration
	SubscriberBuffer int
}

func Load() (Config, error) {
	cfg := Config{
		GRPCAddr:         ":50051",
		CreateQRTimeout:  90 * time.Second,
		SubscriberBuffer: 128,
	}

	if value := strings.TrimSpace(os.Getenv("GRPC_ADDR")); value != "" {
		cfg.GRPCAddr = value
	}

	apiIDRaw := strings.TrimSpace(os.Getenv("TELEGRAM_API_ID"))
	if apiIDRaw == "" {
		return Config{}, fmt.Errorf("TELEGRAM_API_ID is required")
	}

	apiID, err := strconv.Atoi(apiIDRaw)
	if err != nil || apiID <= 0 {
		return Config{}, fmt.Errorf("TELEGRAM_API_ID must be a positive integer")
	}
	cfg.TelegramAPIID = apiID

	cfg.TelegramAPIHash = strings.TrimSpace(os.Getenv("TELEGRAM_API_HASH"))
	if cfg.TelegramAPIHash == "" {
		return Config{}, fmt.Errorf("TELEGRAM_API_HASH is required")
	}
	cfg.TelegramPassword = strings.TrimSpace(os.Getenv("TELEGRAM_PASSWORD"))

	if value := strings.TrimSpace(os.Getenv("CREATE_QR_TIMEOUT")); value != "" {
		duration, err := time.ParseDuration(value)
		if err != nil || duration <= 0 {
			return Config{}, fmt.Errorf("CREATE_QR_TIMEOUT must be a positive duration")
		}
		cfg.CreateQRTimeout = duration
	}

	if value := strings.TrimSpace(os.Getenv("SUBSCRIBER_BUFFER")); value != "" {
		size, err := strconv.Atoi(value)
		if err != nil || size <= 0 {
			return Config{}, fmt.Errorf("SUBSCRIBER_BUFFER must be a positive integer")
		}
		cfg.SubscriberBuffer = size
	}

	return cfg, nil
}
