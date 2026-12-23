package ttl

import (
	"sync"
	"time"

	"gokv/internal/store"
)

// Manager periodically purges expired keys from a Store in the background.
type Manager struct {
	store    *store.Store
	interval time.Duration
	stopCh   chan struct{}
	once     sync.Once
	wg       sync.WaitGroup
}

// NewManager creates a Manager that sweeps s every interval.
// If interval is non-positive, it defaults to 1 second.
func NewManager(s *store.Store, interval time.Duration) *Manager {
	if interval <= 0 {
		interval = time.Second
	}
	return &Manager{
		store:    s,
		interval: interval,
		stopCh:   make(chan struct{}),
	}
}

// Start launches the background expiry goroutine.
func (m *Manager) Start() {
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		ticker := time.NewTicker(m.interval)
		defer ticker.Stop()

		for {
			select {
			case now := <-ticker.C:
				m.store.PurgeExpired(now)
			case <-m.stopCh:
				return
			}
		}
	}()
}

// Stop signals the background goroutine to exit and waits for it.
func (m *Manager) Stop() {
	m.once.Do(func() {
		close(m.stopCh)
	})
	m.wg.Wait()
}
