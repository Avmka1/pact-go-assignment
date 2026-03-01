package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	telegramv1 "pact-go-assignment/api/telegram/v1"
	"pact-go-assignment/internal/session"
)

type fakeManager struct {
	mu sync.Mutex

	createResult session.CreatedSession
	createErr    error

	sessions map[string]*fakeTelegramSession
}

func newFakeManager() *fakeManager {
	return &fakeManager{
		sessions: map[string]*fakeTelegramSession{},
	}
}

func (m *fakeManager) Create(ctx context.Context) (session.CreatedSession, error) {
	if m.createErr != nil {
		return session.CreatedSession{}, m.createErr
	}
	return m.createResult, nil
}

func (m *fakeManager) Get(sessionID string) (session.TelegramSession, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	s, ok := m.sessions[sessionID]
	if !ok {
		return nil, session.ErrSessionNotFound
	}
	return s, nil
}

func (m *fakeManager) Delete(ctx context.Context, sessionID string) error {
	m.mu.Lock()
	s, ok := m.sessions[sessionID]
	if ok {
		delete(m.sessions, sessionID)
	}
	m.mu.Unlock()

	if !ok {
		return session.ErrSessionNotFound
	}

	return s.Close(ctx)
}

type fakeTelegramSession struct {
	mu sync.Mutex

	state session.State

	sendMessageResult int64
	sendMessageErr    error

	subscribers map[int]chan session.IncomingMessage
	nextSubID   int
	closed      bool
}

func newFakeTelegramSession(state session.State) *fakeTelegramSession {
	return &fakeTelegramSession{
		state:       state,
		subscribers: map[int]chan session.IncomingMessage{},
	}
}

func (s *fakeTelegramSession) Start(ctx context.Context) (string, error) {
	return "", nil
}

func (s *fakeTelegramSession) SendMessage(ctx context.Context, peer string, text string) (int64, error) {
	if s.sendMessageErr != nil {
		return 0, s.sendMessageErr
	}
	return s.sendMessageResult, nil
}

func (s *fakeTelegramSession) SubscribeIncoming(ctx context.Context, buffer int) (<-chan session.IncomingMessage, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, session.ErrSessionClosed
	}
	id := s.nextSubID
	s.nextSubID++
	ch := make(chan session.IncomingMessage, buffer)
	s.subscribers[id] = ch
	s.mu.Unlock()

	go func() {
		<-ctx.Done()
		s.mu.Lock()
		channel, ok := s.subscribers[id]
		if ok {
			delete(s.subscribers, id)
		}
		s.mu.Unlock()
		if ok {
			close(channel)
		}
	}()

	return ch, nil
}

func (s *fakeTelegramSession) Close(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	for id, ch := range s.subscribers {
		delete(s.subscribers, id)
		close(ch)
	}
	return nil
}

func (s *fakeTelegramSession) State() session.State {
	return s.state
}

func (s *fakeTelegramSession) emit(msg session.IncomingMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, ch := range s.subscribers {
		ch <- msg
	}
}

type testSubscribeStream struct {
	ctx     context.Context
	updates []*telegramv1.MessageUpdate
}

func (s *testSubscribeStream) SetHeader(md metadata.MD) error  { return nil }
func (s *testSubscribeStream) SendHeader(md metadata.MD) error { return nil }
func (s *testSubscribeStream) SetTrailer(md metadata.MD)       {}
func (s *testSubscribeStream) Context() context.Context        { return s.ctx }
func (s *testSubscribeStream) SendMsg(m interface{}) error     { return nil }
func (s *testSubscribeStream) RecvMsg(m interface{}) error     { return nil }

func (s *testSubscribeStream) Send(update *telegramv1.MessageUpdate) error {
	s.updates = append(s.updates, update)
	return nil
}

func TestCreateSessionReturnsData(t *testing.T) {
	manager := newFakeManager()
	manager.createResult = session.CreatedSession{SessionID: "s-1", QRCode: "qr-data"}
	service := NewTelegramService(manager, 16)

	resp, err := service.CreateSession(context.Background(), &telegramv1.CreateSessionRequest{})
	if err != nil {
		t.Fatalf("create session error: %v", err)
	}
	if resp.GetSessionId() != "s-1" {
		t.Fatalf("unexpected session id: %s", resp.GetSessionId())
	}
	if resp.GetQrCode() != "qr-data" {
		t.Fatalf("unexpected qr code: %s", resp.GetQrCode())
	}
}

func TestSendMessageUnauthorizedMapsToFailedPrecondition(t *testing.T) {
	manager := newFakeManager()
	s := newFakeTelegramSession(session.StateStarting)
	s.sendMessageErr = session.ErrSessionUnauthorized
	manager.sessions["s-1"] = s

	service := NewTelegramService(manager, 16)

	_, err := service.SendMessage(context.Background(), &telegramv1.SendMessageRequest{
		SessionId: "s-1",
		Peer:      "@durov",
		Text:      "hello",
	})
	if err == nil {
		t.Fatalf("expected error")
	}
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition, got %s", status.Code(err))
	}
}

func TestDeleteUnknownSessionMapsToNotFound(t *testing.T) {
	service := NewTelegramService(newFakeManager(), 16)
	_, err := service.DeleteSession(context.Background(), &telegramv1.DeleteSessionRequest{SessionId: "missing"})
	if err == nil {
		t.Fatalf("expected error")
	}
	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound, got %s", status.Code(err))
	}
}

func TestSubscribeMessagesStreamsAndStopsOnDelete(t *testing.T) {
	manager := newFakeManager()
	s := newFakeTelegramSession(session.StateAuthorized)
	manager.sessions["s-1"] = s

	service := NewTelegramService(manager, 4)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream := &testSubscribeStream{ctx: ctx}
	errCh := make(chan error, 1)
	go func() {
		errCh <- service.SubscribeMessages(&telegramv1.SubscribeMessagesRequest{SessionId: "s-1"}, stream)
	}()

	time.Sleep(40 * time.Millisecond)
	s.emit(session.IncomingMessage{
		MessageID: 11,
		From:      "42",
		Text:      "incoming",
		Timestamp: time.Unix(1_700_000_000, 0),
	})

	time.Sleep(40 * time.Millisecond)

	if len(stream.updates) != 1 {
		t.Fatalf("expected exactly one update, got %d", len(stream.updates))
	}
	if stream.updates[0].GetText() != "incoming" {
		t.Fatalf("unexpected update text: %s", stream.updates[0].GetText())
	}

	if err := manager.Delete(context.Background(), "s-1"); err != nil {
		t.Fatalf("delete session: %v", err)
	}

	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, context.Canceled) {
			st, ok := status.FromError(err)
			if !ok || st.Code() != codes.Canceled {
				t.Fatalf("unexpected subscribe error: %v", err)
			}
		}
	case <-time.After(2 * time.Second):
		t.Fatal("subscribe stream did not stop after session delete")
	}
}
