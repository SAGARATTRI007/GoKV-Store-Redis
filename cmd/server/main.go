package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"gokv/config"
	"gokv/internal/persistence"
	"gokv/internal/raft"
	"gokv/internal/server"
	"gokv/internal/store"
	"gokv/internal/ttl"
)

func main() {
	configPath := flag.String("config", "", "path to JSON config file")
	nodeID := flag.String("node-id", "", "unique Raft node ID")
	tcpAddr := flag.String("addr", "", "TCP listen address (e.g. :6379)")
	raftAddr := flag.String("raft-addr", "", "Raft HTTP RPC bind address (e.g. :7000)")
	peersFlag := flag.String("peers", "", "comma-separated peer Raft base URLs (e.g. http://gokv-2:7000,http://gokv-3:7000)")
	dataDir := flag.String("data-dir", "", "directory for WAL and snapshots")
	flag.Parse()

	cfg := config.Default()
	if *configPath != "" {
		loaded, err := config.Load(*configPath)
		if err != nil {
			log.Fatalf("load config: %v", err)
		}
		cfg = loaded
	}
	if *nodeID != "" {
		cfg.NodeID = *nodeID
	}
	if *tcpAddr != "" {
		cfg.TCPAddr = *tcpAddr
	}
	if *raftAddr != "" {
		cfg.RaftAddr = *raftAddr
	}
	if *peersFlag != "" {
		cfg.Peers = splitPeers(*peersFlag)
	}
	if *dataDir != "" {
		cfg.DataDir = *dataDir
	}

	ttlInterval, err := cfg.ParseTTLInterval()
	if err != nil {
		log.Fatalf("invalid ttl_interval: %v", err)
	}
	snapshotInterval, err := cfg.ParseSnapshotInterval()
	if err != nil {
		log.Fatalf("invalid snapshot_interval: %v", err)
	}

	kv := store.New()

	snapPath := filepath.Join(cfg.DataDir, "snapshot.json")
	snap := persistence.NewSnapshotter(snapPath)
	entries, err := snap.Load()
	if err != nil {
		log.Fatalf("load snapshot: %v", err)
	}
	kv.Restore(entries)
	log.Printf("loaded %d keys from snapshot %s", len(entries), snapPath)

	walPath := filepath.Join(cfg.DataDir, "wal.log")
	wal, err := persistence.OpenWAL(walPath)
	if err != nil {
		log.Fatalf("open wal: %v", err)
	}
	defer wal.Close()

	replayed := 0
	err = wal.Replay(func(rec persistence.Record) error {
		replayed++
		switch rec.Op {
		case persistence.OpSet:
			var exp time.Time
			if rec.ExpiresAtUnixNano > 0 {
				exp = time.Unix(0, rec.ExpiresAtUnixNano)
			}
			kv.SetEntry(rec.Key, store.Entry{Value: rec.Value, ExpiresAt: exp})
		case persistence.OpDel:
			kv.Delete(rec.Key)
		}
		return nil
	})
	if err != nil {
		log.Fatalf("replay wal: %v", err)
	}
	log.Printf("replayed %d WAL records from %s", replayed, walPath)

	ttlMgr := ttl.NewManager(kv, ttlInterval)
	ttlMgr.Start()
	defer ttlMgr.Stop()

	fsm := raft.NewFSM(kv)
	raftNode := raft.NewNode(raft.Config{
		ID:       cfg.NodeID,
		BindAddr: cfg.RaftAddr,
		Peers:    cfg.Peers,
	}, fsm)
	if err := raftNode.Start(); err != nil {
		log.Fatalf("start raft node: %v", err)
	}
	defer raftNode.Stop()

	srv := server.NewTCPServer(cfg.TCPAddr, kv, wal, snap, raftNode)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if snapshotInterval > 0 {
		go func() {
			ticker := time.NewTicker(snapshotInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					if err := srv.SaveSnapshot(); err != nil {
						log.Printf("periodic snapshot failed: %v", err)
					}
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	log.Printf("gokv node %s listening on %s (raft=%s, peers=%d)", cfg.NodeID, cfg.TCPAddr, cfg.RaftAddr, len(cfg.Peers))
	if err := srv.Start(ctx); err != nil {
		log.Fatalf("tcp server: %v", err)
	}

	if err := srv.SaveSnapshot(); err != nil {
		log.Printf("final snapshot failed: %v", err)
	}
	log.Printf("gokv node %s stopped", cfg.NodeID)
}

func splitPeers(raw string) []string {
	var peers []string
	for _, p := range strings.Split(raw, ",") {
		trimmed := strings.TrimSpace(p)
		if trimmed != "" {
			peers = append(peers, trimmed)
		}
	}
	return peers
}
