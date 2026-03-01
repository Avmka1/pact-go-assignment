package service

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	telegramv1 "pact-go-assignment/api/telegram/v1"
	"pact-go-assignment/internal/session"
)

type SessionManager interface {
	Create(ctx context.Context) (session.CreatedSession, error)
	Get(sessionID string) (session.TelegramSession, error)
	Delete(ctx context.Context, sessionID string) error
}

type TelegramService struct {
	telegramv1.UnimplementedTelegramServiceServer
	manager          SessionManager
	subscriberBuffer int
}

func NewTelegramService(manager SessionManager, subscriberBuffer int) *TelegramService {
	if subscriberBuffer <= 0 {
		subscriberBuffer = 1
	}

	return &TelegramService{
		manager:          manager,
		subscriberBuffer: subscriberBuffer,
	}
}

func (s *TelegramService) CreateSession(ctx context.Context, req *telegramv1.CreateSessionRequest) (*telegramv1.CreateSessionResponse, error) {
	_ = req

	created, err := s.manager.Create(ctx)
	if err != nil {
		return nil, toStatusError(err)
	}

	return &telegramv1.CreateSessionResponse{
		SessionId: created.SessionID,
		QrCode:    created.QRCode,
	}, nil
}

func (s *TelegramService) DeleteSession(ctx context.Context, req *telegramv1.DeleteSessionRequest) (*telegramv1.DeleteSessionResponse, error) {
	if req == nil || req.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}

	if err := s.manager.Delete(ctx, req.GetSessionId()); err != nil {
		return nil, toStatusError(err)
	}

	return &telegramv1.DeleteSessionResponse{}, nil
}

func (s *TelegramService) SendMessage(ctx context.Context, req *telegramv1.SendMessageRequest) (*telegramv1.SendMessageResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if req.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if req.GetPeer() == "" {
		return nil, status.Error(codes.InvalidArgument, "peer is required")
	}
	if req.GetText() == "" {
		return nil, status.Error(codes.InvalidArgument, "text is required")
	}

	tgSession, err := s.manager.Get(req.GetSessionId())
	if err != nil {
		return nil, toStatusError(err)
	}

	messageID, err := tgSession.SendMessage(ctx, req.GetPeer(), req.GetText())
	if err != nil {
		return nil, toStatusError(err)
	}

	return &telegramv1.SendMessageResponse{MessageId: messageID}, nil
}

func (s *TelegramService) SubscribeMessages(req *telegramv1.SubscribeMessagesRequest, stream telegramv1.TelegramService_SubscribeMessagesServer) error {
	if req == nil || req.GetSessionId() == "" {
		return status.Error(codes.InvalidArgument, "session_id is required")
	}

	tgSession, err := s.manager.Get(req.GetSessionId())
	if err != nil {
		return toStatusError(err)
	}

	messages, err := tgSession.SubscribeIncoming(stream.Context(), s.subscriberBuffer)
	if err != nil {
		return toStatusError(err)
	}

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case msg, ok := <-messages:
			if !ok {
				return nil
			}

			if err := stream.Send(&telegramv1.MessageUpdate{
				MessageId: msg.MessageID,
				From:      msg.From,
				Text:      msg.Text,
				Timestamp: msg.Timestamp.Unix(),
			}); err != nil {
				return toStatusError(err)
			}
		}
	}
}

func toStatusError(err error) error {
	if err == nil {
		return nil
	}

	if errors.Is(err, session.ErrSessionNotFound) {
		return status.Error(codes.NotFound, err.Error())
	}
	if errors.Is(err, session.ErrSessionUnauthorized) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	if errors.Is(err, session.ErrSessionClosed) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}

	return status.Error(codes.Internal, err.Error())
}
