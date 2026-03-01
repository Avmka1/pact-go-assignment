package session

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type testIDProvider struct {
	counter atomic.Int64
}

func (p *testIDProvider) NewID() (string, error) {
	value := p.counter.Add(1)
	return "session-" + strconv.FormatInt(value, 10), nil
}

type fakeFactory struct {
	mu       sync.Mutex
	sessions map[string]*fakeSession
}

func newFakeFactory() *fakeFactory {
	return &fakeFactory{sessions: make(map[string]*fakeSession)}
}

func (f *fakeFactory) New(sessionID string) (TelegramSession, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	s := &fakeSession{qrCode: "qr-" + sessionID}
	f.sessions[sessionID] = s
	return s, nil
}

func (f *fakeFactory) get(sessionID string) *fakeSession {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sessions[sessionID]
}

type fakeSession struct {
	qrCode string

	startCalls atomic.Int64
	closeCalls atomic.Int64
}

func (s *fakeSession) Start(ctx context.Context) (string, error) {
	s.startCalls.Add(1)
	return s.qrCode, nil
}

func (s *fakeSession) SendMessage(ctx context.Context, peer string, text string) (int64, error) {
	return 0, nil
}

func (s *fakeSession) SubscribeIncoming(ctx context.Context, buffer int) (<-chan IncomingMessage, error) {
	ch := make(chan IncomingMessage)
	go func() {
		<-ctx.Done()
		close(ch)
	}()
	return ch, nil
}

func (s *fakeSession) Close(ctx context.Context) error {
	s.closeCalls.Add(1)
	return nil
}

func (s *fakeSession) State() State {
	return StateStarting
}

func TestManagerCreateGetDelete(t *testing.T) {
	factory := newFakeFactory()
	provider := &testIDProvider{}
	manager := NewManager(factory, provider)

	created, err := manager.Create(context.Background())
	if err != nil {
		t.Fatalf("create session: %v", err)
	}

	if created.SessionID == "" {
		t.Fatalf("expected non-empty session id")
	}
	if created.QRCode == "" {
		t.Fatalf("expected non-empty qr code")
	}

	tgSession, err := manager.Get(created.SessionID)
	if err != nil {
		t.Fatalf("get session: %v", err)
	}

	fake, ok := tgSession.(*fakeSession)
	if !ok {
		t.Fatalf("unexpected session type %T", tgSession)
	}

	if fake.startCalls.Load() != 1 {
		t.Fatalf("expected start to be called once, got %d", fake.startCalls.Load())
	}

	if err := manager.Delete(context.Background(), created.SessionID); err != nil {
		t.Fatalf("delete session: %v", err)
	}

	if fake.closeCalls.Load() != 1 {
		t.Fatalf("expected close to be called once, got %d", fake.closeCalls.Load())
	}

	if _, err := manager.Get(created.SessionID); err != ErrSessionNotFound {
		t.Fatalf("expected ErrSessionNotFound after delete, got %v", err)
	}
}

func TestManagerCreateUniqueIDs(t *testing.T) {
	factory := newFakeFactory()
	provider := &testIDProvider{}
	manager := NewManager(factory, provider)

	seen := map[string]struct{}{}
	for i := 0; i < 50; i++ {
		created, err := manager.Create(context.Background())
		if err != nil {
			t.Fatalf("create session %d: %v", i, err)
		}
		if _, exists := seen[created.SessionID]; exists {
			t.Fatalf("duplicate session id: %s", created.SessionID)
		}
		seen[created.SessionID] = struct{}{}
	}
}

func TestManagerDeleteNotFound(t *testing.T) {
	manager := NewManager(newFakeFactory(), &testIDProvider{})
	if err := manager.Delete(context.Background(), "missing"); err != ErrSessionNotFound {
		t.Fatalf("expected ErrSessionNotFound, got %v", err)
	}
}

func TestManagerConcurrentCreateDelete(t *testing.T) {
	factory := newFakeFactory()
	provider := &testIDProvider{}
	manager := NewManager(factory, provider)

	const workers = 20
	const perWorker = 15

	var wg sync.WaitGroup
	wg.Add(workers)

	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < perWorker; j++ {
				created, err := manager.Create(context.Background())
				if err != nil {
					t.Errorf("create session: %v", err)
					return
				}
				if err := manager.Delete(context.Background(), created.SessionID); err != nil {
					t.Errorf("delete session: %v", err)
					return
				}
			}
		}()
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("concurrent create/delete timed out")
	}
}

func TestManagerShutdownClosesAllSessions(t *testing.T) {
	factory := newFakeFactory()
	provider := &testIDProvider{}
	manager := NewManager(factory, provider)

	createdA, err := manager.Create(context.Background())
	if err != nil {
		t.Fatalf("create session a: %v", err)
	}
	createdB, err := manager.Create(context.Background())
	if err != nil {
		t.Fatalf("create session b: %v", err)
	}

	if err := manager.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	if _, err := manager.Get(createdA.SessionID); err != ErrSessionNotFound {
		t.Fatalf("expected first session removed, got %v", err)
	}
	if _, err := manager.Get(createdB.SessionID); err != ErrSessionNotFound {
		t.Fatalf("expected second session removed, got %v", err)
	}

	first := factory.get(createdA.SessionID)
	second := factory.get(createdB.SessionID)

	if first == nil || second == nil {
		t.Fatalf("expected sessions to exist in factory")
	}
	if first.closeCalls.Load() != 1 {
		t.Fatalf("expected first close call count 1, got %d", first.closeCalls.Load())
	}
	if second.closeCalls.Load() != 1 {
		t.Fatalf("expected second close call count 1, got %d", second.closeCalls.Load())
	}
}
