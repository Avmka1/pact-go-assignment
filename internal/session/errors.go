package session

import "errors"

var (
	ErrSessionNotFound     = errors.New("session not found")
	ErrSessionUnauthorized = errors.New("session is not authorized")
	ErrSessionClosed       = errors.New("session is closed")
)
