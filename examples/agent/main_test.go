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

package main

import (
	"testing"

	"github.com/google/ax/pkg/apis/v1alpha1"
)

func TestParseImageVolume(t *testing.T) {
	tests := []struct {
		name      string
		spec      string
		wantName  string
		wantImage string
		wantMount string
		wantErr   bool
	}{
		{
			name:      "registry port and digest",
			spec:      "tools=localhost:5001/cli-tools@sha256:0123456789abcdef:/opt/tools",
			wantName:  "tools",
			wantImage: "localhost:5001/cli-tools@sha256:0123456789abcdef",
			wantMount: "/opt/tools",
		},
		{
			name:      "tag and digest",
			spec:      "tools=ghcr.io/org/cli:v1@sha256:deadbeef:/usr/local/tools",
			wantName:  "tools",
			wantImage: "ghcr.io/org/cli:v1@sha256:deadbeef",
			wantMount: "/usr/local/tools",
		},
		{name: "missing equals", spec: "tools:/opt/tools", wantErr: true},
		{name: "empty name", spec: "=ghcr.io/org/cli@sha256:abc:/opt/tools", wantErr: true},
		{name: "relative mount path", spec: "tools=ghcr.io/org/cli@sha256:abc:opt/tools", wantErr: true},
		{name: "missing mount path", spec: "tools=ghcr.io/org/cli@sha256:abc:", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseImageVolume(tc.spec)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseImageVolume(%q) = %+v, want error", tc.spec, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseImageVolume(%q): %v", tc.spec, err)
			}
			if got.GetName() != tc.wantName || got.GetImage() != tc.wantImage || got.GetMountPath() != tc.wantMount {
				t.Errorf("got %+v, want name=%q image=%q mount=%q", got, tc.wantName, tc.wantImage, tc.wantMount)
			}
		})
	}
}

func TestParsePermissionMode(t *testing.T) {
	cases := map[string]v1alpha1.PermissionMode{
		"":             v1alpha1.PermissionMode_PERMISSION_MODE_ASK,
		"ask":          v1alpha1.PermissionMode_PERMISSION_MODE_ASK,
		"accept-edits": v1alpha1.PermissionMode_PERMISSION_MODE_ACCEPT_EDITS,
		"bypass":       v1alpha1.PermissionMode_PERMISSION_MODE_BYPASS,
	}
	for in, want := range cases {
		got, err := parsePermissionMode(in)
		if err != nil || got != want {
			t.Errorf("parsePermissionMode(%q) = (%v, %v), want (%v, nil)", in, got, err, want)
		}
	}
	if _, err := parsePermissionMode("invalid"); err == nil {
		t.Error("parsePermissionMode(invalid) succeeded, want error")
	}
}

func TestBuildCreateSessionRequest(t *testing.T) {
	req, err := buildCreateSessionRequest(sessionConfig{
		atespace:     "team-a",
		agent:        "claude",
		gateway:      "gw",
		workspace:    "ws",
		cpu:          "2",
		memory:       "4Gi",
		dropAllCaps:  true,
		imageVolumes: []string{"tools=localhost:5001/tools@sha256:abc:/opt/tools"},
		envVars:      []string{"FOO=bar=baz"},
	})
	if err != nil {
		t.Fatalf("buildCreateSessionRequest: %v", err)
	}
	if req.GetAtespace() != "team-a" || req.GetAgent() != "claude" ||
		req.GetGateway().GetName() != "gw" || req.GetWorkspace().GetName() != "ws" {
		t.Fatalf("unexpected top-level fields: %+v", req)
	}
	p := req.GetProfile()
	if p.GetResources().GetLimits().GetCpu() != "2" || p.GetResources().GetLimits().GetMemory() != "4Gi" ||
		!p.GetSecurity().GetDropAllCapabilities() || len(p.GetImageVolumes()) != 1 {
		t.Fatalf("unexpected profile: %+v", p)
	}
	if len(req.GetEnv()) != 1 || req.GetEnv()[0].GetName() != "FOO" || req.GetEnv()[0].GetValue() != "bar=baz" {
		t.Fatalf("unexpected env: %+v", req.GetEnv())
	}
}
