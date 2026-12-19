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

package kvstore

import (
	"errors"
	"time"
)

var ErrNotImplemented = errors.New("not implemented")

type Options struct {
	Now func() time.Time
}

type Store struct {
	opts Options
}

func Open(walPath string, opts Options) (*Store, error) {
	return nil, ErrNotImplemented
}

func (s *Store) Set(key string, val []byte, ttl time.Duration) error {
	return ErrNotImplemented
}

func (s *Store) Get(key string) ([]byte, bool) {
	return nil, false
}

func (s *Store) Delete(key string) error {
	return ErrNotImplemented
}

func (s *Store) Keys() []string {
	return nil
}

func (s *Store) Close() error {
	return nil
}
