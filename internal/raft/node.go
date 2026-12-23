package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"sync"
	"time"
)

// Role represents the current Raft role of a node.
type Role string

const (
	Follower  Role = "follower"
	Candidate Role = "candidate"
	Leader    Role = "leader"
)

// ErrNotLeader is returned when a write is submitted to a non-leader node.
var ErrNotLeader = errors.New("node is not leader")

// Config configures a Raft Node.
type Config struct {
	ID                string
	BindAddr          string
	Peers             []string
	HeartbeatInterval time.Duration
	ElectionTimeout   time.Duration
}

// LogEntry represents a single entry in the replicated Raft log.
type LogEntry struct {
	Term    uint64  `json:"term"`
	Index   uint64  `json:"index"`
	Command Command `json:"command"`
}

type voteRequest struct {
	Term         uint64 `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex uint64 `json:"last_log_index"`
	LastLogTerm  uint64 `json:"last_log_term"`
}

type voteResponse struct {
	Term        uint64 `json:"term"`
	VoteGranted bool   `json:"vote_granted"`
}

type appendRequest struct {
	Term         uint64     `json:"term"`
	LeaderID     string     `json:"leader_id"`
	PrevLogIndex uint64     `json:"prev_log_index"`
	LeaderCommit uint64     `json:"leader_commit"`
	Entries      []LogEntry `json:"entries"`
}

type appendResponse struct {
	Term    uint64 `json:"term"`
	Success bool   `json:"success"`
}

// Node is a lightweight, stdlib-only Raft consensus node supporting leader election,
// heartbeats, and log replication over HTTP/JSON.
type Node struct {
	mu sync.Mutex

	cfg  Config
	fsm  *FSM
	role Role

	currentTerm   uint64
	votedFor      string
	leaderID      string
	log           []LogEntry
	commitIndex   uint64
	lastApplied   uint64
	lastHeartbeat time.Time

	httpServer *http.Server
	httpClient *http.Client
	stopCh     chan struct{}
	once       sync.Once
	wg         sync.WaitGroup
}

// NewNode constructs a new Raft Node.
func NewNode(cfg Config, fsm *FSM) *Node {
	if cfg.ID == "" {
		cfg.ID = "node-1"
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 150 * time.Millisecond
	}
	if cfg.ElectionTimeout <= 0 {
		cfg.ElectionTimeout = 600 * time.Millisecond
	}
	return &Node{
		cfg:           cfg,
		fsm:           fsm,
		role:          Follower,
		lastHeartbeat: time.Now(),
		httpClient: &http.Client{
			Timeout: 500 * time.Millisecond,
		},
		stopCh: make(chan struct{}),
	}
}

// Start launches the optional HTTP RPC server and election/heartbeat loop.
// A single-node cluster (no peers) immediately becomes leader.
func (n *Node) Start() error {
	if n.cfg.BindAddr != "" {
		mux := http.NewServeMux()
		mux.HandleFunc("/raft/vote", n.handleVote)
		mux.HandleFunc("/raft/append", n.handleAppend)
		n.httpServer = &http.Server{
			Addr:    n.cfg.BindAddr,
			Handler: mux,
		}
		n.wg.Add(1)
		go func() {
			defer n.wg.Done()
			_ = n.httpServer.ListenAndServe()
		}()
	}

	if len(n.cfg.Peers) == 0 {
		n.mu.Lock()
		n.role = Leader
		n.currentTerm = 1
		n.leaderID = n.cfg.ID
		n.votedFor = n.cfg.ID
		n.mu.Unlock()
		return nil
	}

	n.wg.Add(1)
	go n.runLoop()
	return nil
}

// Stop shuts down the Raft node and its HTTP server cleanly.
func (n *Node) Stop() {
	n.once.Do(func() {
		close(n.stopCh)
	})
	if n.httpServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = n.httpServer.Shutdown(ctx)
	}
	n.wg.Wait()
}

// Role returns the node's current role.
func (n *Node) Role() Role {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role
}

// IsLeader reports whether this node currently considers itself the leader.
func (n *Node) IsLeader() bool {
	return n.Role() == Leader
}

// LeaderID returns the last known leader ID.
func (n *Node) LeaderID() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}

// Term returns the node's current term.
func (n *Node) Term() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm
}

// Apply appends cmd to the leader's log, replicates it to peers, and applies it to the FSM.
func (n *Node) Apply(cmd Command) error {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return ErrNotLeader
	}
	entry := LogEntry{
		Term:    n.currentTerm,
		Index:   uint64(len(n.log) + 1),
		Command: cmd,
	}
	n.log = append(n.log, entry)
	term := n.currentTerm
	leaderID := n.cfg.ID
	peers := append([]string(nil), n.cfg.Peers...)
	prevIndex := entry.Index - 1
	n.mu.Unlock()

	acks := 1
	quorum := (len(peers)+1)/2 + 1
	if len(peers) > 0 {
		var ackMu sync.Mutex
		var wg sync.WaitGroup
		for _, peer := range peers {
			wg.Add(1)
			go func(peerAddr string) {
				defer wg.Done()
				req := appendRequest{
					Term:         term,
					LeaderID:     leaderID,
					PrevLogIndex: prevIndex,
					LeaderCommit: prevIndex,
					Entries:      []LogEntry{entry},
				}
				resp, err := n.sendAppend(peerAddr, req)
				if err == nil && resp.Success {
					ackMu.Lock()
					acks++
					ackMu.Unlock()
				}
			}(peer)
		}
		wg.Wait()
	}

	if acks < quorum {
		return fmt.Errorf("failed to reach quorum (%d/%d)", acks, quorum)
	}

	n.mu.Lock()
	if entry.Index > n.commitIndex {
		n.commitIndex = entry.Index
	}
	n.applyCommittedLocked()
	n.mu.Unlock()
	return nil
}

func (n *Node) runLoop() {
	defer n.wg.Done()
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	for {
		n.mu.Lock()
		role := n.role
		sinceHB := time.Since(n.lastHeartbeat)
		n.mu.Unlock()

		if role == Leader {
			n.broadcastHeartbeats()
			select {
			case <-time.After(n.cfg.HeartbeatInterval):
			case <-n.stopCh:
				return
			}
			continue
		}

		jitter := time.Duration(rng.Int63n(int64(n.cfg.ElectionTimeout/2) + 1))
		timeout := n.cfg.ElectionTimeout + jitter
		if sinceHB >= timeout {
			n.startElection()
		}

		select {
		case <-time.After(50 * time.Millisecond):
		case <-n.stopCh:
			return
		}
	}
}

func (n *Node) startElection() {
	n.mu.Lock()
	n.role = Candidate
	n.currentTerm++
	term := n.currentTerm
	n.votedFor = n.cfg.ID
	n.lastHeartbeat = time.Now()
	lastIdx := uint64(len(n.log))
	var lastTerm uint64
	if lastIdx > 0 {
		lastTerm = n.log[lastIdx-1].Term
	}
	peers := append([]string(nil), n.cfg.Peers...)
	n.mu.Unlock()

	votes := 1
	quorum := (len(peers)+1)/2 + 1
	var mu sync.Mutex
	var wg sync.WaitGroup

	for _, peer := range peers {
		wg.Add(1)
		go func(peerAddr string) {
			defer wg.Done()
			req := voteRequest{
				Term:         term,
				CandidateID:  n.cfg.ID,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			}
			resp, err := n.sendVote(peerAddr, req)
			if err != nil {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if resp.Term > term {
				n.mu.Lock()
				if resp.Term > n.currentTerm {
					n.currentTerm = resp.Term
					n.role = Follower
					n.votedFor = ""
				}
				n.mu.Unlock()
				return
			}
			if resp.VoteGranted {
				votes++
			}
		}(peer)
	}
	wg.Wait()

	n.mu.Lock()
	if n.role == Candidate && n.currentTerm == term && votes >= quorum {
		n.role = Leader
		n.leaderID = n.cfg.ID
	}
	n.mu.Unlock()
}

func (n *Node) broadcastHeartbeats() {
	n.mu.Lock()
	term := n.currentTerm
	leaderID := n.cfg.ID
	commit := n.commitIndex
	prevIdx := uint64(len(n.log))
	peers := append([]string(nil), n.cfg.Peers...)
	n.mu.Unlock()

	for _, peer := range peers {
		req := appendRequest{
			Term:         term,
			LeaderID:     leaderID,
			PrevLogIndex: prevIdx,
			LeaderCommit: commit,
		}
		resp, err := n.sendAppend(peer, req)
		if err == nil && resp.Term > term {
			n.mu.Lock()
			if resp.Term > n.currentTerm {
				n.currentTerm = resp.Term
				n.role = Follower
				n.votedFor = ""
			}
			n.mu.Unlock()
			return
		}
	}
}

func (n *Node) handleVote(w http.ResponseWriter, r *http.Request) {
	var req voteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term > n.currentTerm {
		n.currentTerm = req.Term
		n.role = Follower
		n.votedFor = ""
	}

	granted := false
	if req.Term >= n.currentTerm && (n.votedFor == "" || n.votedFor == req.CandidateID) {
		n.votedFor = req.CandidateID
		n.lastHeartbeat = time.Now()
		granted = true
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(voteResponse{
		Term:        n.currentTerm,
		VoteGranted: granted,
	})
}

func (n *Node) handleAppend(w http.ResponseWriter, r *http.Request) {
	var req appendRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term < n.currentTerm {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(appendResponse{Term: n.currentTerm, Success: false})
		return
	}

	if req.Term >= n.currentTerm {
		n.currentTerm = req.Term
		n.role = Follower
		n.leaderID = req.LeaderID
		n.lastHeartbeat = time.Now()
	}

	for _, entry := range req.Entries {
		if int(entry.Index) <= len(n.log) {
			n.log[entry.Index-1] = entry
		} else {
			n.log = append(n.log, entry)
		}
	}

	if req.LeaderCommit > n.commitIndex {
		maxCommit := uint64(len(n.log))
		if req.LeaderCommit < maxCommit {
			n.commitIndex = req.LeaderCommit
		} else {
			n.commitIndex = maxCommit
		}
		n.applyCommittedLocked()
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(appendResponse{Term: n.currentTerm, Success: true})
}

func (n *Node) applyCommittedLocked() {
	for n.lastApplied < n.commitIndex && int(n.lastApplied) < len(n.log) {
		entry := n.log[n.lastApplied]
		if n.fsm != nil {
			_ = n.fsm.Apply(entry.Command)
		}
		n.lastApplied++
	}
}

func (n *Node) sendVote(peerAddr string, req voteRequest) (voteResponse, error) {
	var resp voteResponse
	err := n.postJSON(peerAddr+"/raft/vote", req, &resp)
	return resp, err
}

func (n *Node) sendAppend(peerAddr string, req appendRequest) (appendResponse, error) {
	var resp appendResponse
	err := n.postJSON(peerAddr+"/raft/append", req, &resp)
	return resp, err
}

func (n *Node) postJSON(url string, payload any, out any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	res, err := n.httpClient.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("raft rpc %s returned %d", url, res.StatusCode)
	}
	return json.NewDecoder(res.Body).Decode(out)
}
