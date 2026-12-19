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

import "context"

// KVServer wraps a Raft peer to provide a linearizable key-value store.
type KVServer struct {
	rf *Raft
}

// NewKVServer creates a KVServer backed by a new Raft peer.
// If maxRaftState > 0, the server triggers a snapshot whenever persister.RaftStateSize() >= maxRaftState.
func NewKVServer(peers, me int, transport Transport, persister Persister, maxRaftState int) *KVServer {
	return &KVServer{
		rf: NewRaft(peers, me, transport, persister, make(chan ApplyMsg, 256)),
	}
}

// Raft returns the underlying Raft instance (for routing RPCs in tests).
func (kv *KVServer) Raft() *Raft { return kv.rf }

// Execute runs a single client KV request on this server, returning ErrWrongLeader
// if this server is not the leader or loses leadership before commitment.
func (kv *KVServer) Execute(ctx context.Context, req ClientRequest) ClientReply {
	return ClientReply{Err: ErrWrongLeader}
}

// Kill shuts down the KVServer and its Raft peer.
func (kv *KVServer) Kill() {
	if kv.rf != nil {
		kv.rf.Kill()
	}
}

// Clerk is a linearizable client that retries across KVEndpoints until success or context cancellation.
type Clerk struct {
	servers []KVEndpoint
}

// NewClerk creates a new Clerk for the given cluster endpoints.
func NewClerk(servers []KVEndpoint) *Clerk {
	return &Clerk{servers: servers}
}

func (ck *Clerk) Get(ctx context.Context, key string) (string, error) {
	return "", ErrTimeout
}

func (ck *Clerk) Put(ctx context.Context, key, value string) error {
	return ErrTimeout
}

func (ck *Clerk) Append(ctx context.Context, key, value string) error {
	return ErrTimeout
}
