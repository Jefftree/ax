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

// Snapshot discards log entries up through index (inclusive) and persists snapshot.
func (rf *Raft) Snapshot(index int, snapshot []byte) {}

// InstallSnapshot handles an incoming InstallSnapshot RPC.
func (rf *Raft) InstallSnapshot(args InstallSnapshotArgs) InstallSnapshotReply {
	return InstallSnapshotReply{}
}
