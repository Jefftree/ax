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
	"context"
	"time"
)

const (
	coordBudgetPercent                      = 12
	coordBudgetFloor                        = 30 * time.Second
	coordBudgetCap                          = 60 * time.Second
	waveBudgetPercent                       = 45
	waveBudgetFloor                         = 60 * time.Second
	waveBudgetCap                           = 210 * time.Second
	specRound1BudgetPercent                 = 55
	tournamentPhase1BudgetPercent           = 55
	tournamentPhase1EscalationBudgetPercent = 48
	tournamentSynthR2Percent                = 55
	tournamentSynthR2Cap                    = 150 * time.Second
	tournamentSynthR2Floor                  = 60 * time.Second
	tournamentSynthR2EscalationPercent      = 55
	tournamentSynthR2EscalationCap          = 130 * time.Second
	tournamentSynthR2EscalationFloor        = 60 * time.Second
	auditorMinRemainingPercent              = 15
	auditorMinRemainingCap                  = 45 * time.Second
	auditorMinRemainingFloor                = 35 * time.Second
	auditorBudgetFloor                      = 30 * time.Second
	auditorBudgetCap                        = 90 * time.Second
	minOptSynthR3Remaining                  = 100 * time.Second
	minBudgetForHardPhaseMin                = 120 * time.Second
)

// phaseBudget partitions a run's total wall-clock budget across orchestrator
// phases so no stalled worker or coordinator can starve integration or Round 2
// synthesis. When neither ctx nor Config.WallBudget provides a deadline,
// enabled is false and no phase clamping is applied.
type phaseBudget struct {
	enabled  bool
	total    time.Duration
	deadline time.Time
}

func newPhaseBudget(ctx context.Context, wallBudget time.Duration, now time.Time) phaseBudget {
	ctxDeadline, hasCtxDeadline := ctx.Deadline()
	if wallBudget > 0 {
		dl := now.Add(wallBudget)
		total := wallBudget
		if hasCtxDeadline && ctxDeadline.Before(dl) {
			dl = ctxDeadline
			if rem := dl.Sub(now); rem < total {
				total = max(rem, 0)
			}
		}
		if total <= 0 {
			return phaseBudget{}
		}
		return phaseBudget{enabled: true, total: total, deadline: dl}
	}
	if !hasCtxDeadline {
		return phaseBudget{}
	}
	rem := ctxDeadline.Sub(now)
	if rem <= 0 {
		return phaseBudget{}
	}
	return phaseBudget{enabled: true, total: rem, deadline: ctxDeadline}
}

func (p phaseBudget) remaining(now time.Time) time.Duration {
	if !p.enabled {
		return 0
	}
	rem := p.deadline.Sub(now)
	if rem < 0 {
		return 0
	}
	return rem
}

// coordinatorTimeout returns min(12% of total budget, 60s) with a 30s floor on
// real (>=120s) budgets, clamped to remaining budget.
func (p phaseBudget) coordinatorTimeout(now time.Time) time.Duration {
	if !p.enabled {
		return 0
	}
	rem := p.remaining(now)
	if rem <= 0 {
		return 0
	}
	d := p.total * coordBudgetPercent / 100
	if p.total >= minBudgetForHardPhaseMin && d < coordBudgetFloor {
		d = coordBudgetFloor
	}
	if d > coordBudgetCap {
		d = coordBudgetCap
	}
	if d > rem {
		d = rem
	}
	return d
}

// waveTimeout returns 45% of remaining budget (split across remainingWaves),
// with a 60s floor (clamped to keep >=45% of remaining budget for integration)
// on real (>=120s) budgets and a 210s cap.
func (p phaseBudget) waveTimeout(now time.Time, remainingWaves int) time.Duration {
	if !p.enabled {
		return 0
	}
	rem := p.remaining(now)
	if rem <= 0 {
		return 0
	}
	if remainingWaves < 1 {
		remainingWaves = 1
	}
	d := rem * waveBudgetPercent / 100 / time.Duration(remainingWaves)
	if remainingWaves == 1 && p.total >= minBudgetForHardPhaseMin {
		floor := min(waveBudgetFloor, rem*55/100)
		if d < floor {
			d = floor
		}
	}
	if d > waveBudgetCap {
		d = waveBudgetCap
	}
	if d > rem {
		d = rem
	}
	return d
}

// specRound1Timeout returns 55% of remaining budget so Round 2 synthesis always
// receives ~45% of the budget when Rounds > 1.
func (p phaseBudget) specRound1Timeout(now time.Time) time.Duration {
	if !p.enabled {
		return 0
	}
	rem := p.remaining(now)
	if rem <= 0 {
		return 0
	}
	d := rem * specRound1BudgetPercent / 100
	if d > rem {
		d = rem
	}
	return d
}

// tournamentPhase1Timeout returns 55% of remaining budget (or 48% when
// escalation is configured so Phase 2 retains ~52% for synth-r2, w-review, and
// synth-escalate) for parallel full-package builders + adversarial test writers.
func (p phaseBudget) tournamentPhase1Timeout(now time.Time, hasEscalation bool) time.Duration {
	if !p.enabled {
		return 0
	}
	rem := p.remaining(now)
	if rem <= 0 {
		return 0
	}
	pct := time.Duration(tournamentPhase1BudgetPercent)
	if hasEscalation {
		pct = time.Duration(tournamentPhase1EscalationBudgetPercent)
	}
	d := rem * pct / 100
	if d > rem {
		d = rem
	}
	return d
}

// tournamentSynthR2Timeout bounds synth-r2 when escalation is not configured
// to min(55% of remaining wall budget, 150s) with a 60s minimum on real
// (>=120s) budgets (clamped to rem), so a stuck synth-r2 cannot starve
// synth-r3 and w-review.
func (p phaseBudget) tournamentSynthR2Timeout(now time.Time) time.Duration {
	if !p.enabled {
		return 0
	}
	rem := p.remaining(now)
	if rem <= 0 {
		return 0
	}
	d := min(rem*tournamentSynthR2Percent/100, tournamentSynthR2Cap)
	if p.total >= minBudgetForHardPhaseMin && d < tournamentSynthR2Floor {
		d = tournamentSynthR2Floor
	}
	if d > rem {
		d = rem
	}
	return d
}

// tournamentSynthR2EscalationTimeout bounds synth-r2 when escalation is
// configured to min(55% of remaining wall budget, 130s) with a 60s minimum on
// real (>=120s) budgets (clamped to rem), so synth-r2 never consumes all of
// Phase 2 and starves synth-escalate.
func (p phaseBudget) tournamentSynthR2EscalationTimeout(now time.Time) time.Duration {
	if !p.enabled {
		return 0
	}
	rem := p.remaining(now)
	if rem <= 0 {
		return 0
	}
	d := min(rem*tournamentSynthR2EscalationPercent/100, tournamentSynthR2EscalationCap)
	if p.total >= minBudgetForHardPhaseMin && d < tournamentSynthR2EscalationFloor {
		d = tournamentSynthR2EscalationFloor
	}
	if d > rem {
		d = rem
	}
	return d
}

// specAuditorMinRemaining returns the minimum remaining wall budget required
// to launch w-review: min(45s, 15% of total budget), floored at 35s on real
// (>=120s) budgets.
func (p phaseBudget) specAuditorMinRemaining() time.Duration {
	if !p.enabled {
		return 0
	}
	threshold := min(auditorMinRemainingCap, p.total*auditorMinRemainingPercent/100)
	if p.total >= minBudgetForHardPhaseMin && threshold < auditorMinRemainingFloor {
		threshold = auditorMinRemainingFloor
	}
	return threshold
}

// hasSpecAuditorBudget reports whether enough wall budget remains to run the
// adversarial spec auditor (w-review) and optional repair pass.
func (p phaseBudget) hasSpecAuditorBudget(now time.Time) bool {
	if !p.enabled {
		return true
	}
	rem := p.remaining(now)
	return rem > 0 && rem >= p.specAuditorMinRemaining()
}

// auditorTimeout bounds w-review itself so it cannot starve integrator-audit,
// granting min(rem/2, 90s) with a 30s floor on real (>=120s) budgets.
func (p phaseBudget) auditorTimeout(now time.Time) time.Duration {
	if !p.enabled {
		return 0
	}
	rem := p.remaining(now)
	if rem <= 0 {
		return 0
	}
	d := min(rem/2, auditorBudgetCap)
	if p.total >= minBudgetForHardPhaseMin && d < auditorBudgetFloor {
		d = auditorBudgetFloor
	}
	if d > rem {
		d = rem
	}
	return d
}

func withPhaseTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, d)
}
