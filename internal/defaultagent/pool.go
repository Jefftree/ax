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

package defaultagent

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// DefaultWarmPoolGateway is the default Gateway name bound to pre-warmed
	// standby fast-agent actor tasks when WarmPoolGateway is not explicitly set.
	DefaultWarmPoolGateway = "gemini-gw"
	warmPoolTaskPrefix     = "warm-fast-"
	warmPoolLabelKey       = "ax.io/warm-pool"
	warmPoolCreateTimeout  = 60 * time.Second
	warmPoolCleanupTimeout = 15 * time.Second
	warmPoolBaseBackoff    = 250 * time.Millisecond
	warmPoolMaxBackoff     = 5 * time.Second
)

// SessionPoolStats reports point-in-time counters for a SessionPool.
type SessionPoolStats struct {
	Size        int
	Ready       int
	Hits        int64
	Misses      int64
	Provisioned int64
}

type sessionPoolConfig struct {
	size       int
	atespace   string
	image      string
	gateway    string
	fidelity   ateapipb.SnapshotFidelity
	tasks      TaskLifecycle
	backoff    time.Duration
	maxBackoff time.Duration
}

type warmActor struct {
	TaskName string
	Atespace string
	Image    string
	Gateway  string
	Fidelity ateapipb.SnapshotFidelity
}

// SessionPool maintains an in-memory FIFO pool of pre-booted, RUNNING fast-agent
// standby Tasks so eligible CreateSession calls claim a ready sandbox in < 5 ms
// without waiting on cold container/actor provisioning.
type SessionPool struct {
	cfg sessionPoolConfig

	ready  chan warmActor
	refill chan struct{}

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu     sync.Mutex
	closed bool
	owned  map[string]struct{}

	hits        atomic.Int64
	misses      atomic.Int64
	provisioned atomic.Int64
}

func newSessionPool(cfg sessionPoolConfig) *SessionPool {
	if cfg.size <= 0 || strings.TrimSpace(cfg.image) == "" || cfg.tasks == nil {
		return nil
	}
	cfg.atespace = atespaceOrDefault(cfg.atespace)
	cfg.gateway = strings.TrimSpace(cfg.gateway)
	if cfg.gateway == "" {
		cfg.gateway = DefaultWarmPoolGateway
	}
	if cfg.backoff <= 0 {
		cfg.backoff = warmPoolBaseBackoff
	}
	if cfg.maxBackoff <= 0 {
		cfg.maxBackoff = warmPoolMaxBackoff
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &SessionPool{
		cfg:    cfg,
		ready:  make(chan warmActor, cfg.size),
		refill: make(chan struct{}, 1),
		ctx:    ctx,
		cancel: cancel,
		owned:  make(map[string]struct{}),
	}
	p.signalRefill()
	p.wg.Add(1)
	go p.maintainLoop()
	return p
}

// Claim attempts a non-blocking pop of a pre-warmed actor matching the
// requested atespace, image, gateway, and snapshot fidelity. On hit, it triggers
// asynchronous pool replenishment.
func (p *SessionPool) Claim(atespace, image, gateway string, fidelity ateapipb.SnapshotFidelity) (warmActor, bool) {
	if p == nil {
		return warmActor{}, false
	}
	if atespaceOrDefault(atespace) != p.cfg.atespace || image != p.cfg.image || gateway != p.cfg.gateway {
		return warmActor{}, false
	}
	if fidelity != ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED &&
		p.cfg.fidelity != ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED &&
		fidelity != p.cfg.fidelity {
		return warmActor{}, false
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		p.misses.Add(1)
		return warmActor{}, false
	}
	select {
	case actor := <-p.ready:
		delete(p.owned, actor.TaskName)
		p.mu.Unlock()
		p.hits.Add(1)
		p.signalRefill()
		return actor, true
	default:
		p.mu.Unlock()
		p.misses.Add(1)
		p.signalRefill()
		return warmActor{}, false
	}
}

// Return places an unused claimed actor back into the pool (for example, when
// CreateSession fails before persisting the session). If the pool is full or
// closed, the task is deleted immediately so no standby actor leaks.
func (p *SessionPool) Return(actor warmActor) {
	if p == nil || actor.TaskName == "" {
		return
	}
	p.mu.Lock()
	if !p.closed {
		select {
		case p.ready <- actor:
			p.owned[actor.TaskName] = struct{}{}
			p.mu.Unlock()
			return
		default:
		}
	}
	delete(p.owned, actor.TaskName)
	p.mu.Unlock()
	p.deleteTask(actor.TaskName)
}

// OwnsTask reports whether taskName is currently being provisioned or held as
// an unclaimed standby actor by this SessionPool.
func (p *SessionPool) OwnsTask(taskName string) bool {
	if p == nil || taskName == "" {
		return false
	}
	p.mu.Lock()
	_, ok := p.owned[taskName]
	p.mu.Unlock()
	return ok
}

// ReadyCount returns the number of pre-warmed actors currently waiting in the FIFO.
func (p *SessionPool) ReadyCount() int {
	if p == nil {
		return 0
	}
	return len(p.ready)
}

// Stats returns a snapshot of pool capacity, readiness, and hit/miss counters.
func (p *SessionPool) Stats() SessionPoolStats {
	if p == nil {
		return SessionPoolStats{}
	}
	return SessionPoolStats{
		Size:        p.cfg.size,
		Ready:       len(p.ready),
		Hits:        p.hits.Load(),
		Misses:      p.misses.Load(),
		Provisioned: p.provisioned.Load(),
	}
}

// Close stops background provisioning, waits for any in-flight task creations
// to unwind, and deletes all unused standby tasks so zero actors leak.
func (p *SessionPool) Close() {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.cancel()
	p.mu.Unlock()

	p.wg.Wait()

	var toDelete []warmActor
	for {
		select {
		case item := <-p.ready:
			toDelete = append(toDelete, item)
		default:
			for _, item := range toDelete {
				p.deleteTask(item.TaskName)
			}
			return
		}
	}
}

func (p *SessionPool) signalRefill() {
	select {
	case p.refill <- struct{}{}:
	default:
	}
}

func (p *SessionPool) deficit() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return 0
	}
	return max(0, p.cfg.size-len(p.ready))
}

func (p *SessionPool) maintainLoop() {
	defer p.wg.Done()
	backoff := p.cfg.backoff
	for {
		if p.ctx.Err() != nil {
			return
		}
		needed := p.deficit()
		if needed > 0 {
			if err := p.provisionBatch(needed); err != nil {
				if p.ctx.Err() != nil {
					return
				}
				slog.Warn("warm actor pool provisioning failed; backing off",
					"atespace", p.cfg.atespace,
					"gateway", p.cfg.gateway,
					"backoff", backoff,
					"error", err,
				)
				timer := time.NewTimer(backoff)
				select {
				case <-p.ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
				backoff = min(backoff*2, p.cfg.maxBackoff)
				continue
			}
			backoff = p.cfg.backoff
			continue
		}
		select {
		case <-p.ctx.Done():
			return
		case <-p.refill:
		}
	}
}

func (p *SessionPool) provisionBatch(count int) error {
	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	for range count {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := p.provisionOne(); err != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				errMu.Unlock()
			}
		}()
	}
	wg.Wait()
	return firstErr
}

func (p *SessionPool) provisionOne() error {
	if p.ctx.Err() != nil {
		return p.ctx.Err()
	}
	createCtx, cancel := context.WithTimeout(p.ctx, warmPoolCreateTimeout)
	defer cancel()

	taskName := warmPoolTaskPrefix + uuid.NewString()
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return p.ctx.Err()
	}
	p.owned[taskName] = struct{}{}
	p.mu.Unlock()
	unown := func() {
		p.mu.Lock()
		delete(p.owned, taskName)
		p.mu.Unlock()
	}

	profile := supportedAgents["fast"]
	task := &v1alpha1.Task{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindTask,
		Metadata: &v1alpha1.ObjectMeta{
			Name:     taskName,
			Atespace: p.cfg.atespace,
			Labels: map[string]string{
				warmPoolLabelKey: "true",
				"ax.io/agent":    "fast",
			},
		},
		Spec: &v1alpha1.TaskSpec{
			Profile: &v1alpha1.Profile{
				Image:            p.cfg.image,
				SnapshotFidelity: p.cfg.fidelity,
			},
			Commands: []string{"sleep", "infinity"},
			Gateway:  &v1alpha1.GatewayRef{Name: p.cfg.gateway},
			Env:      mergeSessionEnv(profile.envVar, nil),
			Debug:    true,
		},
	}

	if _, err := p.cfg.tasks.CreateTask(createCtx, &v1alpha1.CreateTaskRequest{Task: task}); err != nil {
		unown()
		return err
	}
	if p.ctx.Err() != nil {
		unown()
		p.deleteTask(taskName)
		return p.ctx.Err()
	}
	if _, err := p.cfg.tasks.ResumeTask(createCtx, &v1alpha1.ResumeTaskRequest{
		Atespace: p.cfg.atespace,
		Name:     taskName,
	}); err != nil {
		unown()
		p.deleteTask(taskName)
		return err
	}

	actor := warmActor{
		TaskName: taskName,
		Atespace: p.cfg.atespace,
		Image:    p.cfg.image,
		Gateway:  p.cfg.gateway,
		Fidelity: p.cfg.fidelity,
	}

	p.mu.Lock()
	if p.closed || p.ctx.Err() != nil {
		delete(p.owned, taskName)
		p.mu.Unlock()
		p.deleteTask(taskName)
		return nil
	}
	select {
	case p.ready <- actor:
		p.provisioned.Add(1)
		p.mu.Unlock()
		return nil
	default:
		delete(p.owned, taskName)
		p.mu.Unlock()
		p.deleteTask(taskName)
		return nil
	}
}

func (p *SessionPool) deleteTask(taskName string) {
	p.mu.Lock()
	delete(p.owned, taskName)
	p.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), warmPoolCleanupTimeout)
	defer cancel()
	if _, err := p.cfg.tasks.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{
		Atespace: p.cfg.atespace,
		Name:     taskName,
	}); err != nil && status.Code(err) != codes.NotFound {
		slog.Warn("deleting standby warm pool task", "atespace", p.cfg.atespace, "task", taskName, "error", err)
	}
}
