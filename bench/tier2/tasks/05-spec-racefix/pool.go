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

package racefix

import "sync"

type Pool struct {
	mu    sync.Mutex
	items map[string]string
}

func NewPool() *Pool {
	return &Pool{items: make(map[string]string)}
}

func (p *Pool) GetOrCreate(key string, loader func() (string, error)) (string, error) {
	p.mu.Lock()
	if v, ok := p.items[key]; ok {
		p.mu.Unlock()
		return v, nil
	}
	p.mu.Unlock()

	v, err := loader()
	if err != nil {
		return "", err
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	// BUG 4: writes stale value even if Invalidate(key) ran during loader().
	p.items[key] = v
	return v, nil
}

func (p *Pool) Invalidate(key string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.items, key)
}
