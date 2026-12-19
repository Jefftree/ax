// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package raftkv

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type memPersister struct {
	mu       sync.Mutex
	state    []byte
	snapshot []byte
}

func (p *memPersister) Save(state, snap []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if state != nil {
		p.state = append([]byte(nil), state...)
	} else {
		p.state = nil
	}
	if snap != nil {
		p.snapshot = append([]byte(nil), snap...)
	}
}

func (p *memPersister) ReadRaftState() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]byte(nil), p.state...)
}

func (p *memPersister) ReadSnapshot() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]byte(nil), p.snapshot...)
}

func (p *memPersister) RaftStateSize() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.state)
}

type simNet struct {
	mu         sync.Mutex
	n          int
	rafts      []*Raft
	connected  []bool
	dropPct    int
	maxDelayMs int
	rng        *rand.Rand
	rpcCount   atomic.Int64
}

func newSimNet(n int, seed int64) *simNet {
	conn := make([]bool, n)
	for i := range conn {
		conn[i] = true
	}
	return &simNet{
		n:         n,
		rafts:     make([]*Raft, n),
		connected: conn,
		rng:       rand.New(rand.NewSource(seed)),
	}
}

func (s *simNet) setRaft(i int, rf *Raft) {
	s.mu.Lock()
	s.rafts[i] = rf
	s.mu.Unlock()
}

func (s *simNet) connect(i int, ok bool) {
	s.mu.Lock()
	s.connected[i] = ok
	s.mu.Unlock()
}

func (s *simNet) setUnreliable(dropPct, maxDelayMs int) {
	s.mu.Lock()
	s.dropPct = dropPct
	s.maxDelayMs = maxDelayMs
	s.mu.Unlock()
}

func (s *simNet) route(from, to int) (*Raft, bool) {
	s.rpcCount.Add(1)
	s.mu.Lock()
	if !s.connected[from] || !s.connected[to] || s.rafts[to] == nil {
		s.mu.Unlock()
		return nil, false
	}
	drop := s.dropPct > 0 && s.rng.Intn(100) < s.dropPct
	delay := 0
	if s.maxDelayMs > 0 {
		delay = s.rng.Intn(s.maxDelayMs)
	}
	rf := s.rafts[to]
	s.mu.Unlock()
	if delay > 0 {
		time.Sleep(time.Duration(delay) * time.Millisecond)
	}
	if drop {
		return nil, false
	}
	s.mu.Lock()
	ok := s.connected[from] && s.connected[to] && s.rafts[to] == rf
	s.mu.Unlock()
	return rf, ok
}

type peerTransport struct {
	net *simNet
	me  int
}

func (t *peerTransport) SendRequestVote(peer int, args RequestVoteArgs) (RequestVoteReply, bool) {
	rf, ok := t.net.route(t.me, peer)
	if !ok {
		return RequestVoteReply{}, false
	}
	return rf.RequestVote(args), true
}

func (t *peerTransport) SendAppendEntries(peer int, args AppendEntriesArgs) (AppendEntriesReply, bool) {
	rf, ok := t.net.route(t.me, peer)
	if !ok {
		return AppendEntriesReply{}, false
	}
	return rf.AppendEntries(args), true
}

func (t *peerTransport) SendInstallSnapshot(peer int, args InstallSnapshotArgs) (InstallSnapshotReply, bool) {
	rf, ok := t.net.route(t.me, peer)
	if !ok {
		return InstallSnapshotReply{}, false
	}
	return rf.InstallSnapshot(args), true
}

type raftCluster struct {
	t          *testing.T
	n          int
	net        *simNet
	persisters []*memPersister
	rafts      []*Raft
	applyChs   []chan ApplyMsg
	mu         sync.Mutex
	logs       []map[int]any
	maxIndex   int
	lastSnap   []int
	snapEvery  int
	closed     atomic.Bool
}

func newRaftCluster(t *testing.T, n int, seed int64, snapEvery int) *raftCluster {
	t.Helper()
	gob.Register(KVOp{})
	c := &raftCluster{
		t:          t,
		n:          n,
		net:        newSimNet(n, seed),
		persisters: make([]*memPersister, n),
		rafts:      make([]*Raft, n),
		applyChs:   make([]chan ApplyMsg, n),
		logs:       make([]map[int]any, n),
		lastSnap:   make([]int, n),
		snapEvery:  snapEvery,
	}
	for i := 0; i < n; i++ {
		c.persisters[i] = &memPersister{}
		c.logs[i] = make(map[int]any)
		c.startPeer(i)
	}
	t.Cleanup(c.cleanup)
	return c
}

func (c *raftCluster) startPeer(i int) {
	c.mu.Lock()
	if c.rafts[i] != nil {
		c.rafts[i].Kill()
	}
	ch := make(chan ApplyMsg, 512)
	c.applyChs[i] = ch
	rf := NewRaft(c.n, i, &peerTransport{net: c.net, me: i}, c.persisters[i], ch)
	c.rafts[i] = rf
	c.net.setRaft(i, rf)
	c.mu.Unlock()

	go func(id int, r *Raft, applyCh chan ApplyMsg) {
		for !c.closed.Load() && !r.Killed() {
			select {
			case msg, ok := <-applyCh:
				if !ok {
					return
				}
				c.mu.Lock()
				if msg.SnapshotValid {
					if msg.SnapshotIndex > c.lastSnap[id] {
						var decoded map[int]any
						if len(msg.Snapshot) > 0 {
							_ = gob.NewDecoder(bytes.NewReader(msg.Snapshot)).Decode(&decoded)
						}
						if decoded != nil {
							c.logs[id] = decoded
						}
						c.lastSnap[id] = msg.SnapshotIndex
					}
				} else if msg.CommandValid {
					if prev, exists := c.logs[id][msg.CommandIndex]; exists && prev != msg.Command {
						c.t.Errorf("peer %d index %d mismatch: %v vs %v", id, msg.CommandIndex, prev, msg.Command)
					}
					c.logs[id][msg.CommandIndex] = msg.Command
					if msg.CommandIndex > c.maxIndex {
						c.maxIndex = msg.CommandIndex
					}
					if c.snapEvery > 0 && msg.CommandIndex-c.lastSnap[id] >= c.snapEvery {
						var buf bytes.Buffer
						_ = gob.NewEncoder(&buf).Encode(c.logs[id])
						c.lastSnap[id] = msg.CommandIndex
						snap := buf.Bytes()
						idx := msg.CommandIndex
						c.mu.Unlock()
						r.Snapshot(idx, snap)
						continue
					}
				}
				c.mu.Unlock()
			case <-time.After(10 * time.Millisecond):
			}
		}
	}(i, rf, ch)
}

func (c *raftCluster) crashPeer(i int) {
	c.net.connect(i, false)
	c.mu.Lock()
	if c.rafts[i] != nil {
		c.rafts[i].Kill()
		c.rafts[i] = nil
		c.net.setRaft(i, nil)
	}
	c.logs[i] = make(map[int]any)
	c.mu.Unlock()
}

func (c *raftCluster) cleanup() {
	c.closed.Store(true)
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, rf := range c.rafts {
		if rf != nil {
			rf.Kill()
		}
	}
}

func (c *raftCluster) checkOneLeader() int {
	deadline := time.Now().Add(2500 * time.Millisecond)
	for time.Now().Before(deadline) {
		leaders := map[int][]int{}
		c.mu.Lock()
		for i, rf := range c.rafts {
			c.net.mu.Lock()
			conn := c.net.connected[i]
			c.net.mu.Unlock()
			if rf != nil && conn {
				if term, isL := rf.GetState(); isL {
					leaders[term] = append(leaders[term], i)
				}
			}
		}
		c.mu.Unlock()
		lastTerm := -1
		for term, ls := range leaders {
			if len(ls) > 1 {
				c.t.Fatalf("term %d has %d leaders: %v", term, len(ls), ls)
			}
			if term > lastTerm {
				lastTerm = term
			}
		}
		if lastTerm != -1 {
			return leaders[lastTerm][0]
		}
		time.Sleep(40 * time.Millisecond)
	}
	c.t.Fatalf("expected one leader, got none")
	return -1
}

func (c *raftCluster) checkNoLeader() {
	time.Sleep(600 * time.Millisecond)
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, rf := range c.rafts {
		c.net.mu.Lock()
		conn := c.net.connected[i]
		c.net.mu.Unlock()
		if rf != nil && conn {
			if term, isL := rf.GetState(); isL {
				c.t.Fatalf("expected no leader, got peer %d in term %d", i, term)
			}
		}
	}
}

func (c *raftCluster) nCommitted(index int) (int, any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	var cmd any
	for i := 0; i < c.n; i++ {
		if v, ok := c.logs[i][index]; ok {
			if count > 0 && cmd != v {
				c.t.Fatalf("commit disagreement at index %d: %v vs %v", index, cmd, v)
			}
			count++
			cmd = v
		}
	}
	return count, cmd
}

func (c *raftCluster) one(cmd any, expectedServers int) int {
	deadline := time.Now().Add(3500 * time.Millisecond)
	for time.Now().Before(deadline) {
		index := -1
		c.mu.Lock()
		for i := 0; i < c.n; i++ {
			rf := c.rafts[i]
			c.net.mu.Lock()
			conn := c.net.connected[i]
			c.net.mu.Unlock()
			if rf != nil && conn {
				if idx, _, ok := rf.Start(cmd); ok {
					index = idx
					break
				}
			}
		}
		c.mu.Unlock()
		if index != -1 {
			sub := time.Now().Add(1500 * time.Millisecond)
			for time.Now().Before(sub) {
				nd, v := c.nCommitted(index)
				if nd >= expectedServers {
					if v == cmd {
						return index
					}
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
		}
		time.Sleep(40 * time.Millisecond)
	}
	c.t.Fatalf("one(%v) failed to reach agreement across %d servers", cmd, expectedServers)
	return -1
}

func TestInitialElection(t *testing.T) {
	c := newRaftCluster(t, 3, 1, 0)
	l1 := c.checkOneLeader()
	term1, _ := c.rafts[l1].GetState()
	time.Sleep(600 * time.Millisecond)
	l2 := c.checkOneLeader()
	term2, _ := c.rafts[l2].GetState()
	if term1 != term2 {
		t.Fatalf("term changed unexpectedly without failure: %d -> %d", term1, term2)
	}
}

func TestReElectionAfterPartition(t *testing.T) {
	c := newRaftCluster(t, 3, 2, 0)
	l1 := c.checkOneLeader()
	c.net.connect(l1, false)
	l2 := c.checkOneLeader()
	if l2 == l1 {
		t.Fatalf("disconnected leader %d still reported", l1)
	}
	c.net.connect(l1, true)
	l3 := c.checkOneLeader()
	c.net.connect(l3, false)
	c.net.connect((l3+1)%3, false)
	c.checkNoLeader()
	c.net.connect((l3+1)%3, true)
	c.checkOneLeader()
}

func TestBasicAgreementAndNoAgreementOnMinority(t *testing.T) {
	c := newRaftCluster(t, 3, 3, 0)
	c.one("a", 3)
	l := c.checkOneLeader()
	c.net.connect((l+1)%3, false)
	c.net.connect((l+2)%3, false)
	idx, _, ok := c.rafts[l].Start("minority")
	if !ok {
		t.Fatalf("leader rejected Start")
	}
	time.Sleep(500 * time.Millisecond)
	if n, _ := c.nCommitted(idx); n > 0 {
		t.Fatalf("committed entry %d without quorum (%d)", idx, n)
	}
	c.net.connect((l+1)%3, true)
	c.net.connect((l+2)%3, true)
	c.one("b", 3)
}

func TestFastBacktrackingAfterLongDivergence(t *testing.T) {
	c := newRaftCluster(t, 5, 4, 0)
	c.one("init", 5)
	l1 := c.checkOneLeader()
	for i := 1; i <= 3; i++ {
		c.net.connect((l1+i)%5, false)
	}
	// l1 and (l1+4)%5 are partitioned minority; submit 150 uncommitted entries.
	for i := 0; i < 150; i++ {
		c.rafts[l1].Start(fmt.Sprintf("stale-%d", i))
	}
	// Reconnect majority 3 peers.
	for i := 1; i <= 3; i++ {
		c.net.connect((l1+i)%5, true)
	}
	c.net.connect(l1, false)
	c.net.connect((l1+4)%5, false)
	c.one("maj-1", 3)
	before := c.net.rpcCount.Load()
	c.net.connect(l1, true)
	c.net.connect((l1+4)%5, true)
	c.one("maj-2", 5)
	delta := c.net.rpcCount.Load() - before
	if delta > 400 {
		t.Fatalf("too many RPCs (%d) to reconcile 150-entry divergence (missing fast backtracking?)", delta)
	}
}

func TestPersistAndRestart(t *testing.T) {
	c := newRaftCluster(t, 3, 5, 0)
	c.one(11, 3)
	for i := 0; i < 3; i++ {
		c.crashPeer(i)
	}
	for i := 0; i < 3; i++ {
		c.net.connect(i, true)
		c.startPeer(i)
	}
	c.one(12, 3)
	l := c.checkOneLeader()
	c.crashPeer(l)
	c.one(13, 2)
	c.net.connect(l, true)
	c.startPeer(l)
	c.one(14, 3)
}

func TestUnreliableReplication(t *testing.T) {
	c := newRaftCluster(t, 5, 6, 0)
	c.net.setUnreliable(15, 12)
	for i := 0; i < 15; i++ {
		c.one(fmt.Sprintf("u-%d", i), 3)
	}
	c.net.setUnreliable(0, 0)
	c.one("final", 5)
}

func TestSnapshotCompactionAndCatchUp(t *testing.T) {
	c := newRaftCluster(t, 3, 7, 10)
	for i := 0; i < 15; i++ {
		c.one(i, 3)
	}
	l := c.checkOneLeader()
	victim := (l + 1) % 3
	c.net.connect(victim, false)
	for i := 15; i < 50; i++ {
		c.one(i, 2)
	}
	c.net.connect(victim, true)
	c.one(50, 3)
	if sz := c.persisters[l].RaftStateSize(); sz > 4096 {
		t.Fatalf("expected compacted raft state size <= 4096, got %d", sz)
	}
}

type kvEndpointAdapter struct {
	net *simNet
	mu  sync.Mutex
	srv []*KVServer
	id  int
}

func (a *kvEndpointAdapter) Execute(ctx context.Context, req ClientRequest) ClientReply {
	a.mu.Lock()
	s := a.srv[a.id]
	a.mu.Unlock()
	if s == nil {
		return ClientReply{Err: ErrWrongLeader}
	}
	a.net.mu.Lock()
	ok := a.net.connected[a.id]
	a.net.mu.Unlock()
	if !ok {
		return ClientReply{Err: ErrTimeout}
	}
	return s.Execute(ctx, req)
}

func TestKVDedupAndSnapshotRestart(t *testing.T) {
	const n = 3
	net := newSimNet(n, 8)
	persisters := make([]*memPersister, n)
	srvs := make([]*KVServer, n)
	eps := make([]KVEndpoint, n)
	adapters := make([]*kvEndpointAdapter, n)
	for i := 0; i < n; i++ {
		persisters[i] = &memPersister{}
		srvs[i] = NewKVServer(n, i, &peerTransport{net: net, me: i}, persisters[i], 256)
		net.setRaft(i, srvs[i].Raft())
		adapters[i] = &kvEndpointAdapter{net: net, srv: srvs, id: i}
		eps[i] = adapters[i]
	}
	t.Cleanup(func() {
		for _, s := range srvs {
			if s != nil {
				s.Kill()
			}
		}
	})

	ck := NewClerk(eps)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := ck.Put(ctx, "k", "init"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	// Duplicate raw Execute with same ClientID + Seq must only apply once.
	dupReq := ClientRequest{Kind: OpAppend, Key: "k", Value: "-dup", ClientID: 999999, Seq: 1}
	for attempt := 0; attempt < 2; attempt++ {
		applied := false
		for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); {
			for _, ep := range eps {
				r := ep.Execute(ctx, dupReq)
				if r.Err == nil {
					applied = true
					break
				}
			}
			if applied {
				break
			}
			time.Sleep(30 * time.Millisecond)
		}
		if !applied {
			t.Fatalf("dup attempt %d failed", attempt)
		}
	}
	got, err := ck.Get(ctx, "k")
	if err != nil || got != "init-dup" {
		t.Fatalf("dedup failed: got %q, err %v", got, err)
	}

	// Write enough entries to trigger snapshots.
	for i := 0; i < 40; i++ {
		if err := ck.Put(ctx, fmt.Sprintf("key-%02d", i), fmt.Sprintf("val-%02d-payload", i)); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	// Restart all servers.
	for i := 0; i < n; i++ {
		adapters[i].mu.Lock()
		srvs[i].Kill()
		srvs[i] = nil
		adapters[i].mu.Unlock()
	}
	for i := 0; i < n; i++ {
		s := NewKVServer(n, i, &peerTransport{net: net, me: i}, persisters[i], 256)
		adapters[i].mu.Lock()
		srvs[i] = s
		adapters[i].mu.Unlock()
		net.setRaft(i, s.Raft())
	}
	for i := 0; i < 40; i++ {
		v, err := ck.Get(ctx, fmt.Sprintf("key-%02d", i))
		want := fmt.Sprintf("val-%02d-payload", i)
		if err != nil || v != want {
			t.Fatalf("after restart key-%02d: got %q (%v), want %q", i, v, err, want)
		}
	}
}

func TestKVConcurrentClerks(t *testing.T) {
	const n = 3
	net := newSimNet(n, 9)
	net.setUnreliable(10, 5)
	srvs := make([]*KVServer, n)
	eps := make([]KVEndpoint, n)
	for i := 0; i < n; i++ {
		srvs[i] = NewKVServer(n, i, &peerTransport{net: net, me: i}, &memPersister{}, 512)
		net.setRaft(i, srvs[i].Raft())
		eps[i] = &kvEndpointAdapter{net: net, srv: srvs, id: i}
	}
	t.Cleanup(func() {
		for _, s := range srvs {
			s.Kill()
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	const workers = 5
	const iters = 10
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ck := NewClerk(eps)
			key := fmt.Sprintf("w-%d", id)
			for i := 0; i < iters; i++ {
				if err := ck.Append(ctx, key, "x"); err != nil {
					errCh <- err
					return
				}
			}
			v, err := ck.Get(ctx, key)
			if err != nil {
				errCh <- err
				return
			}
			if len(v) != iters {
				errCh <- fmt.Errorf("worker %d: len=%d want %d", id, len(v), iters)
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestFigure8Churn(t *testing.T) {
	c := newRaftCluster(t, 5, 10, 0)
	c.one("seed", 5)
	rng := rand.New(rand.NewSource(42))
	nup := 5
	for iter := 0; iter < 40; iter++ {
		leader := -1
		for i := 0; i < 5; i++ {
			c.mu.Lock()
			rf := c.rafts[i]
			c.mu.Unlock()
			if rf != nil {
				if _, _, ok := rf.Start(iter); ok {
					leader = i
				}
			}
		}
		if rng.Intn(1000) < 100 {
			time.Sleep(time.Duration(rng.Intn(150)) * time.Millisecond)
		} else {
			time.Sleep(time.Duration(rng.Intn(20)) * time.Millisecond)
		}
		if leader != -1 && rng.Intn(2) == 0 {
			c.crashPeer(leader)
			nup--
		}
		if nup < 3 {
			s := rng.Intn(5)
			c.mu.Lock()
			dead := c.rafts[s] == nil
			c.mu.Unlock()
			if dead {
				c.net.connect(s, true)
				c.startPeer(s)
				nup++
			}
		}
	}
	for i := 0; i < 5; i++ {
		c.mu.Lock()
		dead := c.rafts[i] == nil
		c.mu.Unlock()
		if dead {
			c.net.connect(i, true)
			c.startPeer(i)
		}
	}
	c.one("done", 5)
}
