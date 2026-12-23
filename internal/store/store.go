package store

import (
	"sort"
	"sync"
	"time"
)

// Entry represents a stored value and its optional expiration timestamp.
type Entry struct {
	Value     string    `json:"value"`
	ExpiresAt time.Time `json:"expires_at,omitempty"`
}

// IsExpired reports whether the entry has expired as of now.
func (e Entry) IsExpired(now time.Time) bool {
	return !e.ExpiresAt.IsZero() && !now.Before(e.ExpiresAt)
}

// Store is a thread-safe in-memory key-value store with optional TTL per key.
type Store struct {
	mu   sync.RWMutex
	data map[string]Entry
}

// New creates an empty Store.
func New() *Store {
	return &Store{
		data: make(map[string]Entry),
	}
}

// Set stores key and value with an optional TTL. A non-positive ttl means no expiration.
func (s *Store) Set(key, value string, ttl time.Duration) {
	var expiresAt time.Time
	if ttl > 0 {
		expiresAt = time.Now().Add(ttl)
	}
	s.mu.Lock()
	s.data[key] = Entry{
		Value:     value,
		ExpiresAt: expiresAt,
	}
	s.mu.Unlock()
}

// SetEntry stores an entry with an explicit ExpiresAt timestamp.
// Expired entries are ignored and remove any existing value for key.
func (s *Store) SetEntry(key string, entry Entry) {
	s.mu.Lock()
	if entry.IsExpired(time.Now()) {
		delete(s.data, key)
	} else {
		s.data[key] = entry
	}
	s.mu.Unlock()
}

// Get returns the value for key if present and not expired.
func (s *Store) Get(key string) (string, bool) {
	now := time.Now()
	s.mu.RLock()
	entry, ok := s.data[key]
	s.mu.RUnlock()
	if !ok {
		return "", false
	}
	if entry.IsExpired(now) {
		s.mu.Lock()
		if cur, exists := s.data[key]; exists && cur.IsExpired(now) {
			delete(s.data, key)
		}
		s.mu.Unlock()
		return "", false
	}
	return entry.Value, true
}

// Delete removes key and reports whether a live entry was deleted.
func (s *Store) Delete(key string) bool {
	now := time.Now()
	s.mu.Lock()
	entry, ok := s.data[key]
	if ok {
		delete(s.data, key)
	}
	s.mu.Unlock()
	return ok && !entry.IsExpired(now)
}

// Exists reports whether key is present and not expired.
func (s *Store) Exists(key string) bool {
	_, ok := s.Get(key)
	return ok
}

// Keys returns all non-expired keys in sorted order.
func (s *Store) Keys() []string {
	now := time.Now()
	s.mu.RLock()
	keys := make([]string, 0, len(s.data))
	for k, e := range s.data {
		if !e.IsExpired(now) {
			keys = append(keys, k)
		}
	}
	s.mu.RUnlock()
	sort.Strings(keys)
	return keys
}

// Len returns the count of non-expired entries.
func (s *Store) Len() int {
	now := time.Now()
	s.mu.RLock()
	count := 0
	for _, e := range s.data {
		if !e.IsExpired(now) {
			count++
		}
	}
	s.mu.RUnlock()
	return count
}

// PurgeExpired removes all entries expired as of now and returns how many were removed.
func (s *Store) PurgeExpired(now time.Time) int {
	s.mu.Lock()
	removed := 0
	for k, e := range s.data {
		if e.IsExpired(now) {
			delete(s.data, k)
			removed++
		}
	}
	s.mu.Unlock()
	return removed
}

// Snapshot returns a copy of all non-expired entries.
func (s *Store) Snapshot() map[string]Entry {
	now := time.Now()
	s.mu.RLock()
	out := make(map[string]Entry, len(s.data))
	for k, e := range s.data {
		if !e.IsExpired(now) {
			out[k] = e
		}
	}
	s.mu.RUnlock()
	return out
}

// Restore replaces the store contents with non-expired entries from snap.
func (s *Store) Restore(snap map[string]Entry) {
	now := time.Now()
	next := make(map[string]Entry, len(snap))
	for k, e := range snap {
		if !e.IsExpired(now) {
			next[k] = e
		}
	}
	s.mu.Lock()
	s.data = next
	s.mu.Unlock()
}
