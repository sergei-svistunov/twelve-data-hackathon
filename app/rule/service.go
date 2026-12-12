package rule

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"
)

// Runtime is whatever executes rules: the stream engine, the feed subscriptions, the daily worker.
type Runtime interface {
	RuleAdded(user string, r *Rule)
	RuleRemoved(r *Rule)
}

type Service struct {
	repo *Repository
	rt   Runtime
}

func NewService(repo *Repository, rt Runtime) *Service { return &Service{repo: repo, rt: rt} }

func newID() string {
	var b [6]byte
	rand.Read(b[:])
	return "r_" + hex.EncodeToString(b[:])
}

func (s *Service) Create(ctx context.Context, user string, body []byte) (*Rule, error) {
	r, err := Parse(body)
	if err != nil {
		return nil, &ValidationError{err}
	}
	r.ID, r.CreatedAt = newID(), time.Now().UTC()
	if err := s.repo.Insert(ctx, user, r); err != nil {
		return nil, err
	}
	s.rt.RuleAdded(user, r)
	return r, nil
}

func (s *Service) List(ctx context.Context, user string) ([]*Rule, error) {
	return s.repo.ListByUser(ctx, user)
}

func (s *Service) Get(ctx context.Context, user, id string) (*Rule, error) {
	return s.repo.Get(ctx, user, id)
}

func (s *Service) Delete(ctx context.Context, user, id string) error {
	r, err := s.repo.Get(ctx, user, id)
	stale := errors.Is(err, ErrStale)
	if err != nil && !stale {
		return err
	}
	found, err := s.repo.Delete(ctx, user, id)
	if err != nil {
		return err
	}
	// A concurrent delete of the same rule already released its symbols.
	if !found {
		return ErrNotFound
	}
	// A stale rule was never loaded into the runtime.
	if !stale {
		s.rt.RuleRemoved(r)
	}
	return nil
}

// ValidationError marks an error caused by the request, to be answered with 400.
type ValidationError struct{ Err error }

func (e *ValidationError) Error() string { return e.Err.Error() }
func (e *ValidationError) Unwrap() error { return e.Err }
