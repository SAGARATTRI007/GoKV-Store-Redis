package raft

import (
	"encoding/json"
	"fmt"
	"time"

	"gokv/internal/store"
)

// CommandType identifies a replicated state machine mutation.
type CommandType string

const (
	CmdSet CommandType = "SET"
	CmdDel CommandType = "DEL"
)

// Command is a replicated mutation applied to the FSM.
type Command struct {
	Type              CommandType `json:"type"`
	Key               string      `json:"key"`
	Value             string      `json:"value,omitempty"`
	ExpiresAtUnixNano int64       `json:"expires_at,omitempty"`
}

// FSM applies replicated Raft commands to the underlying key-value store.
type FSM struct {
	store *store.Store
}

// NewFSM creates a new FSM backed by s.
func NewFSM(s *store.Store) *FSM {
	return &FSM{store: s}
}

// Apply executes cmd against the store.
func (f *FSM) Apply(cmd Command) error {
	switch cmd.Type {
	case CmdSet:
		var expiresAt time.Time
		if cmd.ExpiresAtUnixNano > 0 {
			expiresAt = time.Unix(0, cmd.ExpiresAtUnixNano)
		}
		f.store.SetEntry(cmd.Key, store.Entry{
			Value:     cmd.Value,
			ExpiresAt: expiresAt,
		})
		return nil
	case CmdDel:
		f.store.Delete(cmd.Key)
		return nil
	default:
		return fmt.Errorf("unknown raft command type %q", cmd.Type)
	}
}

// Snapshot serializes the current store state as JSON bytes.
func (f *FSM) Snapshot() ([]byte, error) {
	return json.Marshal(f.store.Snapshot())
}

// Restore replaces the store state from JSON bytes produced by Snapshot.
func (f *FSM) Restore(data []byte) error {
	entries := make(map[string]store.Entry)
	if err := json.Unmarshal(data, &entries); err != nil {
		return fmt.Errorf("decode fsm snapshot: %w", err)
	}
	f.store.Restore(entries)
	return nil
}
