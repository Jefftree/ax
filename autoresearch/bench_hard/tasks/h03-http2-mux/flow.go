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

package h2mux

// FlowWindow tracks an HTTP/2 flow-control window (connection or stream).
type FlowWindow struct{}

func NewFlowWindow(initial int64) *FlowWindow { return &FlowWindow{} }
func (f *FlowWindow) Available() int64        { return 0 }
func (f *FlowWindow) Consume(n int64) bool    { return false }
func (f *FlowWindow) Add(delta int64) error   { return nil }
