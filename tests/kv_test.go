package tests

import (
	"bufio"
	"context"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gokv/internal/persistence"
	"gokv/internal/protocol"
	"gokv/internal/raft"
	"gokv/internal/server"
	"gokv/internal/store"
	"gokv/internal/ttl"
)

func TestProtocolParseCommand(t *testing.T) {
	cmd, err := protocol.ParseCommand(`set greeting "hello world" ex 10`)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cmd.Name != "SET" {
		t.Fatalf("expected SET, got %q", cmd.Name)
	}
	want := []string{"greeting", "hello world", "ex", "10"}
	if len(cmd.Args) != len(want) {
		t.Fatalf("expected %d args, got %v", len(want), cmd.Args)
	}
	for i := range want {
		if cmd.Args[i] != want[i] {
			t.Fatalf("arg[%d]: want %q, got %q", i, want[i], cmd.Args[i])
		}
	}

	if _, err := protocol.ParseCommand("   \r\n"); err != protocol.ErrEmptyCommand {
		t.Fatalf("expected ErrEmptyCommand, got %v", err)
	}
	if _, err := protocol.ParseCommand(`SET key "unterminated`); err == nil {
		t.Fatal("expected error for unterminated quote")
	}
}

func TestStoreCRUDAndTTL(t *testing.T) {
	s := store.New()
	s.Set("k1", "v1", 0)
	s.Set("temp", "v2", 60*time.Millisecond)

	if v, ok := s.Get("k1"); !ok || v != "v1" {
		t.Fatalf("expected k1=v1, got %q (ok=%v)", v, ok)
	}
	if !s.Exists("temp") {
		t.Fatal("expected temp to exist before expiry")
	}

	time.Sleep(90 * time.Millisecond)
	if _, ok := s.Get("temp"); ok {
		t.Fatal("expected temp to be expired")
	}

	if !s.Delete("k1") {
		t.Fatal("expected deleting k1 to return true")
	}
	if s.Delete("k1") {
		t.Fatal("expected deleting missing k1 to return false")
	}
}

func TestTTLManagerPurge(t *testing.T) {
	s := store.New()
	s.Set("ephemeral", "gone", 50*time.Millisecond)
	mgr := ttl.NewManager(s, 30*time.Millisecond)
	mgr.Start()
	defer mgr.Stop()

	time.Sleep(130 * time.Millisecond)
	if s.Len() != 0 {
		t.Fatalf("expected store to be empty after purge, got %d keys", s.Len())
	}
}

func TestPersistenceWALAndSnapshot(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")
	snapPath := filepath.Join(dir, "snapshot.json")

	wal, err := persistence.OpenWAL(walPath)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	defer wal.Close()

	if err := wal.Append(persistence.Record{Op: persistence.OpSet, Key: "a", Value: "1"}); err != nil {
		t.Fatalf("append wal: %v", err)
	}
	if err := wal.Append(persistence.Record{Op: persistence.OpSet, Key: "b", Value: "2"}); err != nil {
		t.Fatalf("append wal: %v", err)
	}
	if err := wal.Append(persistence.Record{Op: persistence.OpDel, Key: "a"}); err != nil {
		t.Fatalf("append wal: %v", err)
	}

	replayed := store.New()
	err = wal.Replay(func(rec persistence.Record) error {
		switch rec.Op {
		case persistence.OpSet:
			replayed.Set(rec.Key, rec.Value, 0)
		case persistence.OpDel:
			replayed.Delete(rec.Key)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("replay wal: %v", err)
	}
	if _, ok := replayed.Get("a"); ok {
		t.Fatal("expected key a to be deleted after replay")
	}
	if v, ok := replayed.Get("b"); !ok || v != "2" {
		t.Fatalf("expected key b=2, got %q (ok=%v)", v, ok)
	}

	snap := persistence.NewSnapshotter(snapPath)
	if err := snap.Save(replayed.Snapshot()); err != nil {
		t.Fatalf("save snapshot: %v", err)
	}
	loaded, err := snap.Load()
	if err != nil {
		t.Fatalf("load snapshot: %v", err)
	}
	if len(loaded) != 1 || loaded["b"].Value != "2" {
		t.Fatalf("unexpected snapshot contents: %+v", loaded)
	}

	if err := wal.Truncate(); err != nil {
		t.Fatalf("truncate wal: %v", err)
	}
	count := 0
	if err := wal.Replay(func(rec persistence.Record) error { count++; return nil }); err != nil {
		t.Fatalf("replay truncated wal: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected 0 records after truncate, got %d", count)
	}
}

func TestSingleNodeRaftApply(t *testing.T) {
	s := store.New()
	fsm := raft.NewFSM(s)
	node := raft.NewNode(raft.Config{ID: "node-1"}, fsm)
	if err := node.Start(); err != nil {
		t.Fatalf("start node: %v", err)
	}
	defer node.Stop()

	if !node.IsLeader() {
		t.Fatal("expected single-node cluster to elect itself leader")
	}
	if err := node.Apply(raft.Command{Type: raft.CmdSet, Key: "raftkey", Value: "ok"}); err != nil {
		t.Fatalf("apply set: %v", err)
	}
	if v, ok := s.Get("raftkey"); !ok || v != "ok" {
		t.Fatalf("expected raftkey=ok, got %q (ok=%v)", v, ok)
	}
}

func TestTCPServerEndToEnd(t *testing.T) {
	dir := t.TempDir()
	s := store.New()
	wal, err := persistence.OpenWAL(filepath.Join(dir, "wal.log"))
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	defer wal.Close()
	snap := persistence.NewSnapshotter(filepath.Join(dir, "snapshot.json"))
	node := raft.NewNode(raft.Config{ID: "test-node"}, raft.NewFSM(s))
	if err := node.Start(); err != nil {
		t.Fatalf("start raft: %v", err)
	}
	defer node.Stop()

	srv := server.NewTCPServer("127.0.0.1:0", s, wal, snap, node)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- srv.Start(ctx)
	}()

	// Wait briefly for listener to bind.
	var addr string
	for i := 0; i < 50; i++ {
		if a := srv.Addr(); a != "127.0.0.1:0" {
			addr = a
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if addr == "" {
		t.Fatal("server did not bind listener in time")
	}

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial server: %v", err)
	}
	defer conn.Close()
	r := bufio.NewReader(conn)

	send := func(cmd string) string {
		t.Helper()
		if _, err := io.WriteString(conn, cmd+"\n"); err != nil {
			t.Fatalf("write %q: %v", cmd, err)
		}
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("read response for %q: %v", cmd, err)
		}
		return strings.TrimSpace(line)
	}

	if got := send("PING"); got != "+PONG" {
		t.Fatalf("PING: got %q", got)
	}
	if got := send(`SET name "gokv"`); got != "+OK" {
		t.Fatalf("SET: got %q", got)
	}
	if got := send("GET name"); got != "+gokv" {
		t.Fatalf("GET: got %q", got)
	}
	if got := send("EXISTS name"); got != ":1" {
		t.Fatalf("EXISTS: got %q", got)
	}
	if got := send("KEYS"); got != "*1 name" {
		t.Fatalf("KEYS: got %q", got)
	}
	if got := send("SNAPSHOT"); got != "+OK" {
		t.Fatalf("SNAPSHOT: got %q", got)
	}
	if got := send("DEL name"); got != ":1" {
		t.Fatalf("DEL: got %q", got)
	}
	if got := send("GET name"); got != "(nil)" {
		t.Fatalf("GET after DEL: got %q", got)
	}
	if got := send("QUIT"); got != "+BYE" {
		t.Fatalf("QUIT: got %q", got)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("server exited with error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not shut down in time")
	}
}
