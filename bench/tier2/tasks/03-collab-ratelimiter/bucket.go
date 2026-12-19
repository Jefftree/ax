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

package ratelimiter

import "time"

type Limiter interface {
	Allow(now time.Time) bool
	AllowN(now time.Time, n int) bool
}

type TokenBucket struct{}

func NewTokenBucket(ratePerSec float64, burst int) *TokenBucket { return &TokenBucket{} }
func (b *TokenBucket) Allow(now time.Time) bool                 { return false }
func (b *TokenBucket) AllowN(now time.Time, n int) bool         { return false }
