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
	"context"
	"errors"
)

var (
	ErrWrongLeader = errors.New("raftkv: wrong leader")
	ErrTimeout     = errors.New("raftkv: timeout")
	ErrClosed      = errors.New("raftkv: closed")
)

// Transport delivers RPCs between peers in a cluster.
// Implementations may drop, delay, or reorder messages (returning false on failure).
type Transport interface {
	SendRequestVote(peer int, args RequestVoteArgs) (RequestVoteReply, bool)
	SendAppendEntries(peer int, args AppendEntriesArgs) (AppendEntriesReply, bool)
	SendInstallSnapshot(peer int, args InstallSnapshotArgs) (InstallSnapshotReply, bool)
}

// Persister stores durable Raft state and snapshots across restarts.
type Persister interface {
	Save(raftState []byte, snapshot []byte)
	ReadRaftState() []byte
	ReadSnapshot() []byte
	RaftStateSize() int
}

// ApplyMsg is emitted on applyCh when a log entry is committed or a snapshot is installed.
type ApplyMsg struct {
	CommandValid bool
	Command      any
	CommandIndex int
	CommandTerm  int

	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

// LogEntry represents a single entry in the Raft log (1-indexed; index 0 is a dummy/snapshot sentinel).
type LogEntry struct {
	Term    int
	Index   int
	Command any
}

type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictTerm  int // -1 if follower log is shorter than PrevLogIndex
	ConflictIndex int // first index of ConflictTerm, or len(log) if shorter
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderID          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}

// OpKind identifies a KV store operation.
type OpKind string

const (
	OpGet    OpKind = "Get"
	OpPut    OpKind = "Put"
	OpAppend OpKind = "Append"
)

// KVOp is the command serialized into Raft log entries.
type KVOp struct {
	Kind     OpKind
	Key      string
	Value    string
	ClientID int64
	Seq      int64
}

// ClientRequest is passed to KVServer.Execute.
type ClientRequest struct {
	Kind     OpKind
	Key      string
	Value    string
	ClientID int64
	Seq      int64
}

// ClientReply is returned by KVServer.Execute.
type ClientReply struct {
	Value string
	Err   error
}

// KVEndpoint is used by Clerk to issue requests to a specific KVServer.
type KVEndpoint interface {
	Execute(ctx context.Context, req ClientRequest) ClientReply
}
