package telegram

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/telegram/auth/qrlogin"
	"github.com/gotd/td/telegram/message"
	"github.com/gotd/td/telegram/message/unpack"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"pact-go-assignment/internal/session"
)

type GotdSession struct {
	sessionID       string
	apiID           int
	apiHash         string
	password        string
	createQRTimeout time.Duration

	client     *telegram.Client
	dispatcher tg.UpdateDispatcher
	sender     *message.Sender

	stateMu sync.RWMutex
	state   session.State

	started atomic.Bool
	closed  atomic.Bool

	runCancel context.CancelFunc
	runErrCh  chan error

	subscribersMu sync.Mutex
	subscribers   map[int]chan session.IncomingMessage
	nextSubID     int

	finalizeOnce sync.Once
}

func NewGotdSession(sessionID string, apiID int, apiHash string, password string, storagePath string, createQRTimeout time.Duration) *GotdSession {
	dispatcher := tg.NewUpdateDispatcher()
	client := telegram.NewClient(apiID, apiHash, telegram.Options{
		SessionStorage: &telegram.FileSessionStorage{Path: storagePath},
		UpdateHandler:  dispatcher,
	})

	s := &GotdSession{
		sessionID:       sessionID,
		apiID:           apiID,
		apiHash:         apiHash,
		password:        password,
		createQRTimeout: createQRTimeout,
		client:          client,
		dispatcher:      dispatcher,
		sender:          message.NewSender(tg.NewClient(client)),
		state:           session.StateStarting,
		subscribers:     make(map[int]chan session.IncomingMessage),
	}

	dispatcher.OnNewMessage(s.onNewMessage)
	dispatcher.OnNewChannelMessage(s.onNewChannelMessage)

	return s
}

func (s *GotdSession) Start(ctx context.Context) (string, error) {
	if s.started.Swap(true) {
		return "", fmt.Errorf("session %s already started", s.sessionID)
	}

	runCtx, runCancel := context.WithCancel(ctx)
	s.runCancel = runCancel
	s.runErrCh = make(chan error, 1)

	qrCodeCh := make(chan string, 1)
	s.setState(session.StateWaitingQR)

	go func() {
		err := s.client.Run(runCtx, func(ctx context.Context) error {
			loggedIn := qrlogin.OnLoginToken(s.dispatcher)

			_, err := s.client.QR().Auth(ctx, loggedIn, func(ctx context.Context, token qrlogin.Token) error {
				select {
				case qrCodeCh <- token.URL():
				default:
				}
				return nil
			})
			if err != nil {
				if tgerr.Is(err, "SESSION_PASSWORD_NEEDED") {
					if s.password == "" {
						return fmt.Errorf("telegram 2fa password is required, set TELEGRAM_PASSWORD")
					}
					_, passErr := auth.NewClient(s.client.API(), rand.Reader, s.apiID, s.apiHash).Password(ctx, s.password)
					if passErr != nil {
						return passErr
					}
				} else {
					return err
				}
			}

			s.setState(session.StateAuthorized)

			<-ctx.Done()
			return nil
		})

		if errors.Is(err, context.Canceled) {
			err = nil
		}

		s.runErrCh <- err
		close(s.runErrCh)
		s.finalize(err)
	}()

	timer := time.NewTimer(s.createQRTimeout)
	defer timer.Stop()

	select {
	case qrCode := <-qrCodeCh:
		return qrCode, nil
	case err := <-s.runErrCh:
		if err == nil {
			return "", session.ErrSessionClosed
		}
		return "", err
	case <-timer.C:
		_ = s.Close(context.Background())
		return "", fmt.Errorf("qr timeout reached")
	case <-ctx.Done():
		_ = s.Close(context.Background())
		return "", ctx.Err()
	}
}

func (s *GotdSession) SendMessage(ctx context.Context, peer string, text string) (int64, error) {
	if s.State() != session.StateAuthorized {
		return 0, session.ErrSessionUnauthorized
	}
	if s.closed.Load() {
		return 0, session.ErrSessionClosed
	}

	updates, err := s.sender.Resolve(peer).Text(ctx, text)
	if err != nil {
		return 0, err
	}

	messageID, err := unpack.MessageID(updates, nil)
	if err != nil {
		return 0, err
	}

	return int64(messageID), nil
}

func (s *GotdSession) SubscribeIncoming(ctx context.Context, buffer int) (<-chan session.IncomingMessage, error) {
	if s.closed.Load() {
		return nil, session.ErrSessionClosed
	}

	if buffer <= 0 {
		buffer = 1
	}

	ch := make(chan session.IncomingMessage, buffer)

	s.subscribersMu.Lock()
	id := s.nextSubID
	s.nextSubID++
	s.subscribers[id] = ch
	s.subscribersMu.Unlock()

	go func() {
		<-ctx.Done()
		s.removeSubscriber(id)
	}()

	return ch, nil
}

func (s *GotdSession) Close(ctx context.Context) error {
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}

	if s.State() == session.StateAuthorized {
		logoutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, _ = s.client.API().AuthLogOut(logoutCtx)
		cancel()
	}

	if s.runCancel != nil {
		s.runCancel()
	}

	if s.runErrCh != nil {
		select {
		case err, ok := <-s.runErrCh:
			if ok && err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	s.finalize(nil)
	return nil
}

func (s *GotdSession) State() session.State {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	return s.state
}

func (s *GotdSession) setState(state session.State) {
	s.stateMu.Lock()
	s.state = state
	s.stateMu.Unlock()
}

func (s *GotdSession) finalize(err error) {
	s.finalizeOnce.Do(func() {
		s.setState(session.StateClosed)

		s.subscribersMu.Lock()
		for id, ch := range s.subscribers {
			delete(s.subscribers, id)
			close(ch)
		}
		s.subscribersMu.Unlock()
	})

	_ = err
}

func (s *GotdSession) onNewMessage(ctx context.Context, entities tg.Entities, update *tg.UpdateNewMessage) error {
	msg, ok := update.Message.(*tg.Message)
	if !ok {
		return nil
	}
	return s.pushIncoming(msg)
}

func (s *GotdSession) onNewChannelMessage(ctx context.Context, entities tg.Entities, update *tg.UpdateNewChannelMessage) error {
	msg, ok := update.Message.(*tg.Message)
	if !ok {
		return nil
	}
	return s.pushIncoming(msg)
}

func (s *GotdSession) pushIncoming(msg *tg.Message) error {
	if msg.Out {
		return nil
	}
	if msg.Message == "" {
		return nil
	}

	from, _ := msg.GetFromID()
	peer := msg.GetPeerID()

	incoming := session.IncomingMessage{
		MessageID: int64(msg.ID),
		From:      peerToString(from, peer),
		Text:      msg.Message,
		Timestamp: time.Unix(int64(msg.GetDate()), 0).UTC(),
	}

	s.broadcast(incoming)
	return nil
}

func (s *GotdSession) broadcast(msg session.IncomingMessage) {
	s.subscribersMu.Lock()
	defer s.subscribersMu.Unlock()

	for _, ch := range s.subscribers {
		select {
		case ch <- msg:
		default:
			select {
			case <-ch:
			default:
			}
			select {
			case ch <- msg:
			default:
			}
		}
	}
}

func (s *GotdSession) removeSubscriber(id int) {
	s.subscribersMu.Lock()
	ch, ok := s.subscribers[id]
	if ok {
		delete(s.subscribers, id)
	}
	s.subscribersMu.Unlock()

	if ok {
		close(ch)
	}
}

func peerToString(primary tg.PeerClass, fallback tg.PeerClass) string {
	if value := formatPeer(primary); value != "" {
		return value
	}
	if value := formatPeer(fallback); value != "" {
		return value
	}
	return ""
}

func formatPeer(peer tg.PeerClass) string {
	switch p := peer.(type) {
	case *tg.PeerUser:
		return strconv.FormatInt(p.UserID, 10)
	case *tg.PeerChat:
		return strconv.FormatInt(p.ChatID, 10)
	case *tg.PeerChannel:
		return strconv.FormatInt(p.ChannelID, 10)
	default:
		return ""
	}
}
