package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"gokv/internal/persistence"
	"gokv/internal/protocol"
	"gokv/internal/raft"
	"gokv/internal/store"
)

// TCPServer serves the gokv text protocol over TCP.
type TCPServer struct {
	addr        string
	store       *store.Store
	wal         *persistence.WAL
	snapshotter *persistence.Snapshotter
	raftNode    *raft.Node

	ln net.Listener
	wg sync.WaitGroup
}

// NewTCPServer constructs a TCPServer listening on addr.
func NewTCPServer(
	addr string,
	s *store.Store,
	wal *persistence.WAL,
	snap *persistence.Snapshotter,
	node *raft.Node,
) *TCPServer {
	return &TCPServer{
		addr:        addr,
		store:       s,
		wal:         wal,
		snapshotter: snap,
		raftNode:    node,
	}
}

// Start begins accepting connections and blocks until ctx is cancelled or Close is called.
func (s *TCPServer) Start(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.addr, err)
	}
	s.ln = ln

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				break
			}
			continue
		}
		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			s.handleConn(c)
		}(conn)
	}

	s.wg.Wait()
	return nil
}

// Addr returns the bound listener address, or the configured address before Start.
func (s *TCPServer) Addr() string {
	if s.ln != nil {
		return s.ln.Addr().String()
	}
	return s.addr
}

// Close closes the listening socket.
func (s *TCPServer) Close() error {
	if s.ln != nil {
		return s.ln.Close()
	}
	return nil
}

func (s *TCPServer) handleConn(conn net.Conn) {
	defer conn.Close()
	reader := bufio.NewReader(conn)

	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			return
		}

		cmd, err := protocol.ParseCommand(line)
		if err != nil {
			if errors.Is(err, protocol.ErrEmptyCommand) {
				continue
			}
			_, _ = io.WriteString(conn, protocol.FormatError(err.Error()))
			continue
		}

		if cmd.Name == "QUIT" {
			_, _ = io.WriteString(conn, protocol.FormatOK("BYE"))
			return
		}

		resp := s.execute(cmd)
		if _, err := io.WriteString(conn, resp); err != nil {
			return
		}
	}
}

func (s *TCPServer) execute(cmd protocol.Command) string {
	switch cmd.Name {
	case "PING":
		if len(cmd.Args) > 0 {
			return protocol.FormatOK(strings.Join(cmd.Args, " "))
		}
		return protocol.FormatOK("PONG")

	case "SET":
		return s.execSet(cmd.Args)

	case "GET":
		if len(cmd.Args) != 1 {
			return protocol.FormatError("usage: GET key")
		}
		val, ok := s.store.Get(cmd.Args[0])
		if !ok {
			return protocol.FormatNil()
		}
		return protocol.FormatOK(val)

	case "DEL":
		if len(cmd.Args) != 1 {
			return protocol.FormatError("usage: DEL key")
		}
		return s.execDel(cmd.Args[0])

	case "EXISTS":
		if len(cmd.Args) != 1 {
			return protocol.FormatError("usage: EXISTS key")
		}
		if s.store.Exists(cmd.Args[0]) {
			return protocol.FormatInt(1)
		}
		return protocol.FormatInt(0)

	case "KEYS":
		return protocol.FormatList(s.store.Keys())

	case "SNAPSHOT":
		if err := s.SaveSnapshot(); err != nil {
			return protocol.FormatError(err.Error())
		}
		return protocol.FormatOK("OK")

	case "INFO":
		role := "standalone"
		term := uint64(0)
		leader := ""
		if s.raftNode != nil {
			role = string(s.raftNode.Role())
			term = s.raftNode.Term()
			leader = s.raftNode.LeaderID()
		}
		info := fmt.Sprintf("keys=%d role=%s term=%d leader=%s", s.store.Len(), role, term, leader)
		return protocol.FormatOK(info)

	default:
		return protocol.FormatError("unknown command " + cmd.Name)
	}
}

func (s *TCPServer) execSet(args []string) string {
	if len(args) != 2 && len(args) != 4 {
		return protocol.FormatError("usage: SET key value [EX seconds]")
	}
	key, val := args[0], args[1]
	var expiresAt time.Time
	if len(args) == 4 {
		if strings.ToUpper(args[2]) != "EX" {
			return protocol.FormatError("usage: SET key value [EX seconds]")
		}
		secs, err := strconv.Atoi(args[3])
		if err != nil || secs <= 0 {
			return protocol.FormatError("EX seconds must be a positive integer")
		}
		expiresAt = time.Now().Add(time.Duration(secs) * time.Second)
	}

	var expNano int64
	if !expiresAt.IsZero() {
		expNano = expiresAt.UnixNano()
	}

	if s.raftNode != nil {
		if err := s.raftNode.Apply(raft.Command{
			Type:              raft.CmdSet,
			Key:               key,
			Value:             val,
			ExpiresAtUnixNano: expNano,
		}); err != nil {
			return protocol.FormatError(err.Error())
		}
	} else {
		s.store.SetEntry(key, store.Entry{Value: val, ExpiresAt: expiresAt})
	}

	if s.wal != nil {
		if err := s.wal.Append(persistence.Record{
			Op:                persistence.OpSet,
			Key:               key,
			Value:             val,
			ExpiresAtUnixNano: expNano,
		}); err != nil {
			return protocol.FormatError("wal append: " + err.Error())
		}
	}
	return protocol.FormatOK("OK")
}

func (s *TCPServer) execDel(key string) string {
	existed := s.store.Exists(key)

	if s.raftNode != nil {
		if err := s.raftNode.Apply(raft.Command{
			Type: raft.CmdDel,
			Key:  key,
		}); err != nil {
			return protocol.FormatError(err.Error())
		}
	} else {
		s.store.Delete(key)
	}

	if s.wal != nil {
		if err := s.wal.Append(persistence.Record{
			Op:  persistence.OpDel,
			Key: key,
		}); err != nil {
			return protocol.FormatError("wal append: " + err.Error())
		}
	}
	if existed {
		return protocol.FormatInt(1)
	}
	return protocol.FormatInt(0)
}

// SaveSnapshot persists the current store state and truncates the WAL.
func (s *TCPServer) SaveSnapshot() error {
	if s.snapshotter == nil {
		return errors.New("snapshotter not configured")
	}
	if err := s.snapshotter.Save(s.store.Snapshot()); err != nil {
		return err
	}
	if s.wal != nil {
		return s.wal.Truncate()
	}
	return nil
}
