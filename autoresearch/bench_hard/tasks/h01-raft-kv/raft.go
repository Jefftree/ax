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

import "sync"

// Raft implements a single Raft consensus peer.
type Raft struct {
	mu        sync.Mutex
	peers     int
	me        int
	transport Transport
	persister Persister
	applyCh   chan ApplyMsg
}

// NewRaft creates and starts a Raft peer with the given peer count, peer index,
// transport, persister, and apply channel.
func NewRaft(peers, me int, transport Transport, persister Persister, applyCh chan ApplyMsg) *Raft {
	return &Raft{
		peers:     peers,
		me:        me,
		transport: transport,
		persister: persister,
		applyCh:   applyCh,
	}
}

// GetState returns the current term and whether this peer believes it is the leader.
func (rf *Raft) GetState() (term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return 0, false
}

// Start proposes a new command to the Raft log if this peer is the leader.
// Returns (index, term, isLeader). Does not wait for commitment.
func (rf *Raft) Start(command any) (index int, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return -1, 0, false
}

// Kill stops all background goroutines for this peer.
func (rf *Raft) Kill() {}

// Killed reports whether Kill has been called.
func (rf *Raft) Killed() bool { return false }
