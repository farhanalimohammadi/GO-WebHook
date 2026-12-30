package id

import (
	"fmt"
	"sync"

	"github.com/google/uuid"
)

// Generator creates globally unique, time-sortable identifiers.
type Generator interface {
	New() (string, error)
	NewUUID() (uuid.UUID, error)
}

// UUIDv7Generator generates RFC 9562 UUIDv7 identifiers (48-bit timestamp prefix for B-Tree locality).
type UUIDv7Generator struct{}

func NewUUIDv7() UUIDv7Generator {
	return UUIDv7Generator{}
}

func (UUIDv7Generator) NewUUID() (uuid.UUID, error) {
	u, err := uuid.NewV7()
	if err != nil {
		return uuid.Nil, fmt.Errorf("generate uuidv7: %w", err)
	}
	return u, nil
}

func (g UUIDv7Generator) New() (string, error) {
	u, err := g.NewUUID()
	if err != nil {
		return "", err
	}
	return u.String(), nil
}

// StaticGenerator yields deterministic IDs in tests.
type StaticGenerator struct {
	mu  sync.Mutex
	ids []uuid.UUID
	idx int
}

func NewStatic(ids ...uuid.UUID) *StaticGenerator {
	copied := make([]uuid.UUID, len(ids))
	copy(copied, ids)
	return &StaticGenerator{ids: copied}
}

func (s *StaticGenerator) NewUUID() (uuid.UUID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.ids) == 0 {
		return uuid.Nil, fmt.Errorf("static id generator has no configured IDs")
	}
	if s.idx >= len(s.ids) {
		return s.ids[len(s.ids)-1], nil
	}
	u := s.ids[s.idx]
	s.idx++
	return u, nil
}

func (s *StaticGenerator) New() (string, error) {
	u, err := s.NewUUID()
	if err != nil {
		return "", err
	}
	return u.String(), nil
}
