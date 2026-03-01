package session

import (
	"context"
	"time"
)

type State string

const (
	StateStarting   State = "starting"
	StateWaitingQR  State = "waiting_qr"
	StateAuthorized State = "authorized"
	StateClosed     State = "closed"
)

type IncomingMessage struct {
	MessageID int64
	From      string
	Text      string
	Timestamp time.Time
}

type TelegramSession interface {
	Start(ctx context.Context) (string, error)
	SendMessage(ctx context.Context, peer string, text string) (int64, error)
	SubscribeIncoming(ctx context.Context, buffer int) (<-chan IncomingMessage, error)
	Close(ctx context.Context) error
	State() State
}

type TelegramFactory interface {
	New(sessionID string) (TelegramSession, error)
}
