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

package heisenbroker

import "time"

// SweepRetention evicts expired messages (older than RetentionTTL) from all topics,
// preserving any message still unacknowledged by an active subscriber.
func (b *Broker) SweepRetention() int {
	cutoff := b.now().Add(-b.cfg.RetentionTTL).UnixNano()
	b.mu.Lock()
	topics := make([]*Topic, 0, len(b.topics))
	for _, t := range b.topics {
		topics = append(topics, t)
	}
	b.mu.Unlock()

	total := 0
	for _, t := range topics {
		total += t.ring.Evict(cutoff, 0)
	}
	return total
}

func (b *Broker) startRetentionLoop() {
	if b.cfg.SweepInterval <= 0 {
		return
	}
	ticker := time.NewTicker(b.cfg.SweepInterval)
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				b.SweepRetention()
			case <-b.stopCh:
				return
			}
		}
	}()
}
