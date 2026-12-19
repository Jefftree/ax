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

package scheduler

import (
	"context"
	"errors"
)

var (
	ErrNotImplemented = errors.New("not implemented")
	ErrCycle          = errors.New("dependency cycle detected")
	ErrMissingDep     = errors.New("missing dependency")
	ErrDuplicateJob   = errors.New("duplicate job id")
)

type Status string

const (
	StatusSucceeded Status = "succeeded"
	StatusFailed    Status = "failed"
	StatusSkipped   Status = "skipped"
	StatusCanceled  Status = "canceled"
)

type Job struct {
	ID         string
	Priority   int
	Deps       []string
	MaxRetries int
	Fn         func(ctx context.Context) error
}

type Result struct {
	Status   Status
	Attempts int
	Err      error
}
