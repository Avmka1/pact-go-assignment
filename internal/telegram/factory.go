package telegram

import (
	"os"
	"path/filepath"
	"time"

	"pact-go-assignment/internal/session"
)

type Factory struct {
	apiID           int
	apiHash         string
	password        string
	createQRTimeout time.Duration
	sessionDir      string
}

func NewFactory(apiID int, apiHash string, password string, createQRTimeout time.Duration) *Factory {
	baseDir := filepath.Join(os.TempDir(), "pact-go-assignment", "sessions")
	return &Factory{
		apiID:           apiID,
		apiHash:         apiHash,
		password:        password,
		createQRTimeout: createQRTimeout,
		sessionDir:      baseDir,
	}
}

func (f *Factory) New(sessionID string) (session.TelegramSession, error) {
	if err := os.MkdirAll(f.sessionDir, 0o755); err != nil {
		return nil, err
	}

	storagePath := filepath.Join(f.sessionDir, sessionID+".json")
	return NewGotdSession(sessionID, f.apiID, f.apiHash, f.password, storagePath, f.createQRTimeout), nil
}
