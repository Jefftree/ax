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

package orchestrator

import (
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strings"
	"sync"
	"time"
)

type workerHealth struct {
	lastProgress time.Time
	lastErrHash  string
	repeatCount  int
	stalled      bool
}

// StallDetector identifies workers making no progress or repeating identical
// errors across retries.
type StallDetector struct {
	mu          sync.Mutex
	idleTimeout time.Duration
	maxRepeats  int
	workers     map[string]*workerHealth
}

// NewStallDetector creates a StallDetector. maxRepeats <= 0 defaults to 2.
func NewStallDetector(idleTimeout time.Duration, maxRepeats int) *StallDetector {
	if maxRepeats <= 0 {
		maxRepeats = 2
	}
	return &StallDetector{
		idleTimeout: idleTimeout,
		maxRepeats:  maxRepeats,
		workers:     make(map[string]*workerHealth),
	}
}

// RecordProgress resets the worker's idle timer and repeat-error counter.
func (d *StallDetector) RecordProgress(worker string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	h := d.getLocked(worker)
	h.lastProgress = time.Now()
	h.lastErrHash = ""
	h.repeatCount = 0
}

// RecordError records an error for worker and reports whether the worker has
// now hit the repeated-identical-error stall threshold.
func (d *StallDetector) RecordError(worker, errMsg string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	h := d.getLocked(worker)
	sig := hashError(errMsg)
	if sig == h.lastErrHash {
		h.repeatCount++
	} else {
		h.lastErrHash = sig
		h.repeatCount = 1
	}
	if h.repeatCount >= d.maxRepeats {
		h.stalled = true
		return true
	}
	return false
}

// CheckIdle marks and returns workers that have been idle longer than idleTimeout.
func (d *StallDetector) CheckIdle(now time.Time) []string {
	if d.idleTimeout <= 0 {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	var stalled []string
	for id, h := range d.workers {
		if now.Sub(h.lastProgress) >= d.idleTimeout {
			h.stalled = true
			stalled = append(stalled, id)
		}
	}
	sort.Strings(stalled)
	return stalled
}

// StalledWorkers returns all workers currently flagged as stalled.
func (d *StallDetector) StalledWorkers() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []string
	for id, h := range d.workers {
		if h.stalled {
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out
}

func (d *StallDetector) getLocked(worker string) *workerHealth {
	h, ok := d.workers[worker]
	if !ok {
		h = &workerHealth{lastProgress: time.Now()}
		d.workers[worker] = h
	}
	return h
}

func hashError(msg string) string {
	norm := strings.Join(strings.Fields(strings.TrimSpace(msg)), " ")
	sum := sha256.Sum256([]byte(norm))
	return hex.EncodeToString(sum[:8])
}
