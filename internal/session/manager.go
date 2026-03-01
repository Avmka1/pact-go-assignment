package session

import (
	"context"
	"fmt"
	"sync"

	"github.com/google/uuid"
)

type IDProvider interface {
	NewID() (string, error)
}

type UUIDProvider struct{}

func (UUIDProvider) NewID() (string, error) {
	return uuid.NewString(), nil
}

type CreatedSession struct {
	SessionID string
	QRCode    string
}

type Manager struct {
	mu         sync.RWMutex
	sessions   map[string]*managedSession
	factory    TelegramFactory
	idProvider IDProvider
}

type managedSession struct {
	session TelegramSession
	cancel  context.CancelFunc
}

func NewManager(factory TelegramFactory, idProvider IDProvider) *Manager {
	if idProvider == nil {
		idProvider = UUIDProvider{}
	}

	return &Manager{
		sessions:   make(map[string]*managedSession),
		factory:    factory,
		idProvider: idProvider,
	}
}

func (m *Manager) Create(ctx context.Context) (CreatedSession, error) {
	if m.factory == nil {
		return CreatedSession{}, fmt.Errorf("session factory is not configured")
	}

	sessionID, err := m.idProvider.NewID()
	if err != nil {
		return CreatedSession{}, fmt.Errorf("generate session id: %w", err)
	}

	tgSession, err := m.factory.New(sessionID)
	if err != nil {
		return CreatedSession{}, fmt.Errorf("create telegram session: %w", err)
	}

	runCtx, cancel := context.WithCancel(context.Background())

	m.mu.Lock()
	m.sessions[sessionID] = &managedSession{
		session: tgSession,
		cancel:  cancel,
	}
	m.mu.Unlock()

	select {
	case <-ctx.Done():
		m.mu.Lock()
		delete(m.sessions, sessionID)
		m.mu.Unlock()
		cancel()
		_ = tgSession.Close(context.Background())
		return CreatedSession{}, ctx.Err()
	default:
	}

	qrCode, err := tgSession.Start(runCtx)
	if err != nil {
		m.mu.Lock()
		delete(m.sessions, sessionID)
		m.mu.Unlock()
		cancel()
		_ = tgSession.Close(context.Background())
		return CreatedSession{}, err
	}

	return CreatedSession{
		SessionID: sessionID,
		QRCode:    qrCode,
	}, nil
}

func (m *Manager) Get(sessionID string) (TelegramSession, error) {
	m.mu.RLock()
	entry, ok := m.sessions[sessionID]
	m.mu.RUnlock()
	if !ok {
		return nil, ErrSessionNotFound
	}

	return entry.session, nil
}

func (m *Manager) Delete(ctx context.Context, sessionID string) error {
	m.mu.Lock()
	entry, ok := m.sessions[sessionID]
	if ok {
		delete(m.sessions, sessionID)
	}
	m.mu.Unlock()

	if !ok {
		return ErrSessionNotFound
	}

	entry.cancel()
	if err := entry.session.Close(ctx); err != nil {
		return err
	}

	return nil
}

func (m *Manager) Shutdown(ctx context.Context) error {
	m.mu.Lock()
	entries := make([]*managedSession, 0, len(m.sessions))
	for id, entry := range m.sessions {
		delete(m.sessions, id)
		entries = append(entries, entry)
	}
	m.mu.Unlock()

	var firstErr error
	for _, entry := range entries {
		entry.cancel()
		if err := entry.session.Close(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	return firstErr
}
