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

package registry

import (
	"context"
	"time"

	"example.com/minirpc/pkg/wire"
)

// Registry manages Service.Method handlers, reflection registration,
// middleware chains, and deadline-propagating dispatch.
type Registry struct{}

var _ wire.Registry = (*Registry)(nil)

// New returns an empty thread-safe Registry.
func New() *Registry {
	return &Registry{}
}

func (r *Registry) Register(service, method string, h wire.Handler) error {
	return wire.ErrNotImplemented
}

func (r *Registry) RegisterService(service string, receiver any) error {
	return wire.ErrNotImplemented
}

func (r *Registry) Use(mw ...wire.Middleware) {}

func (r *Registry) Dispatch(ctx context.Context, req wire.Request, deadline time.Duration) (wire.Response, error) {
	return wire.Response{}, wire.ErrNotImplemented
}

func (r *Registry) Methods() []string {
	return nil
}
