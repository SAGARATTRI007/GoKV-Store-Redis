package config

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// Config holds runtime configuration for a gokv server node.
type Config struct {
	NodeID           string   `json:"node_id"`
	TCPAddr          string   `json:"tcp_addr"`
	RaftAddr         string   `json:"raft_addr"`
	Peers            []string `json:"peers"`
	DataDir          string   `json:"data_dir"`
	TTLInterval      string   `json:"ttl_interval"`
	SnapshotInterval string   `json:"snapshot_interval"`
}

// Default returns sensible defaults for running a single-node server locally.
func Default() Config {
	return Config{
		NodeID:           "node-1",
		TCPAddr:          ":6379",
		RaftAddr:         "",
		Peers:            nil,
		DataDir:          "./data",
		TTLInterval:      "1s",
		SnapshotInterval: "30s",
	}
}

// Load reads a JSON config file, starting from Default values.
func Load(path string) (Config, error) {
	cfg := Default()
	data, err := os.ReadFile(path)
	if err != nil {
		return cfg, fmt.Errorf("read config %q: %w", path, err)
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		return cfg, fmt.Errorf("parse config %q: %w", path, err)
	}
	return cfg, nil
}

// ParseTTLInterval parses TTLInterval as a time.Duration.
func (c Config) ParseTTLInterval() (time.Duration, error) {
	if c.TTLInterval == "" {
		return time.Second, nil
	}
	return time.ParseDuration(c.TTLInterval)
}

// ParseSnapshotInterval parses SnapshotInterval as a time.Duration.
func (c Config) ParseSnapshotInterval() (time.Duration, error) {
	if c.SnapshotInterval == "" {
		return 0, nil
	}
	return time.ParseDuration(c.SnapshotInterval)
}
