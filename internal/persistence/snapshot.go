package persistence

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"gokv/internal/store"
)

// Snapshotter saves and loads point-in-time JSON snapshots atomically.
type Snapshotter struct {
	path string
}

// NewSnapshotter creates a Snapshotter targeting path.
func NewSnapshotter(path string) *Snapshotter {
	return &Snapshotter{path: path}
}

// Save writes entries to a temporary file and atomically renames it into place.
func (s *Snapshotter) Save(entries map[string]store.Entry) error {
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create snapshot dir: %w", err)
	}

	data, err := json.MarshalIndent(entries, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal snapshot: %w", err)
	}

	tmpPath := s.path + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("open temp snapshot %q: %w", tmpPath, err)
	}

	if _, err := f.Write(data); err != nil {
		f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("write temp snapshot: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("sync temp snapshot: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close temp snapshot: %w", err)
	}

	if err := os.Rename(tmpPath, s.path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("rename snapshot: %w", err)
	}
	return nil
}

// Load reads entries from the snapshot file. It returns an empty map if no snapshot exists.
func (s *Snapshotter) Load() (map[string]store.Entry, error) {
	data, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return make(map[string]store.Entry), nil
		}
		return nil, fmt.Errorf("read snapshot %q: %w", s.path, err)
	}
	if len(data) == 0 {
		return make(map[string]store.Entry), nil
	}

	entries := make(map[string]store.Entry)
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, fmt.Errorf("decode snapshot %q: %w", s.path, err)
	}
	return entries, nil
}
