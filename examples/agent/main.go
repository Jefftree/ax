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

// Command agent sends a prompt to the default agent over AgentService.
//
// It reaches ax-server the way the ax CLI does, through the port-forward of the
// current kubeconfig context. It creates a session, sends -prompt (auto-approving
// tool permission requests), streams events until the session is idle again, and
// deletes the session on exit.
//
// The default agent needs only the API key, in a Secret of the atespace:
//
//	kubectl create secret generic gemini-api-secret \
//	  --from-literal=GEMINI_API_KEY="$GEMINI_API_KEY"
//	go run ./examples/agent -prompt "List the files in /workspace"
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strings"

	"github.com/google/ax/client"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

const defaultPrompt = `Create a Node.js script /workspace/fib.js that prints the first 10 Fibonacci
numbers (comma-separated), add a unit test in /workspace/fib.test.js using
node:test, and run the tests with node --test.`

type stringSliceFlag []string

func (s *stringSliceFlag) String() string { return strings.Join(*s, ",") }
func (s *stringSliceFlag) Set(v string) error {
	*s = append(*s, v)
	return nil
}

type sessionConfig struct {
	atespace       string
	agent          string
	gateway        string
	workspace      string
	cpu            string
	memory         string
	dropAllCaps    bool
	imageVolumes   []string
	envVars        []string
	permissionMode string
}

func parsePermissionMode(s string) (v1alpha1.PermissionMode, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "ask":
		return v1alpha1.PermissionMode_PERMISSION_MODE_ASK, nil
	case "accept-edits", "accept_edits":
		return v1alpha1.PermissionMode_PERMISSION_MODE_ACCEPT_EDITS, nil
	case "bypass":
		return v1alpha1.PermissionMode_PERMISSION_MODE_BYPASS, nil
	default:
		return v1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED, fmt.Errorf("unsupported -permission-mode %q (want ask, accept-edits, or bypass)", s)
	}
}

// parseImageVolume parses a "name=image:mountPath" flag value. Because image
// references may include registry ports, tags, and @sha256: digests, the mount
// path is split on the last ":" after the first "=".
func parseImageVolume(spec string) (*v1alpha1.ImageVolume, error) {
	volName, rest, ok := strings.Cut(spec, "=")
	if !ok || volName == "" {
		return nil, fmt.Errorf("invalid -image-volume %q (want name=image:mountPath)", spec)
	}
	sep := strings.LastIndex(rest, ":")
	if sep <= 0 || sep == len(rest)-1 {
		return nil, fmt.Errorf("invalid -image-volume %q (want name=image:mountPath)", spec)
	}
	imageRef := rest[:sep]
	mountPath := rest[sep+1:]
	if !strings.HasPrefix(mountPath, "/") {
		return nil, fmt.Errorf("invalid -image-volume %q: mountPath %q must be an absolute path", spec, mountPath)
	}
	return &v1alpha1.ImageVolume{
		Name:      volName,
		Image:     imageRef,
		MountPath: mountPath,
	}, nil
}

func parseEnvVar(spec string) (*v1alpha1.EnvVar, error) {
	k, v, ok := strings.Cut(spec, "=")
	if !ok || k == "" {
		return nil, fmt.Errorf("invalid -env %q (want K=V)", spec)
	}
	return &v1alpha1.EnvVar{Name: k, Value: v}, nil
}

func buildCreateSessionRequest(cfg sessionConfig) (*v1alpha1.CreateSessionRequest, error) {
	req := &v1alpha1.CreateSessionRequest{
		Atespace: cfg.atespace,
		Agent:    cfg.agent,
	}
	if cfg.gateway != "" {
		req.Gateway = &v1alpha1.GatewayRef{Name: cfg.gateway}
	}
	if cfg.workspace != "" {
		req.Workspace = &v1alpha1.WorkspaceRef{Name: cfg.workspace}
	}
	var profile *v1alpha1.Profile
	ensureProfile := func() *v1alpha1.Profile {
		if profile == nil {
			profile = &v1alpha1.Profile{}
		}
		return profile
	}
	if cfg.cpu != "" || cfg.memory != "" {
		ensureProfile().Resources = &v1alpha1.ResourcesSpec{
			Limits: &v1alpha1.ResourceList{
				Cpu:    cfg.cpu,
				Memory: cfg.memory,
			},
		}
	}
	if cfg.dropAllCaps {
		ensureProfile().Security = &v1alpha1.ProfileSecurity{DropAllCapabilities: true}
	}
	for _, raw := range cfg.imageVolumes {
		iv, err := parseImageVolume(raw)
		if err != nil {
			return nil, err
		}
		ensureProfile().ImageVolumes = append(profile.ImageVolumes, iv)
	}
	req.Profile = profile
	for _, raw := range cfg.envVars {
		ev, err := parseEnvVar(raw)
		if err != nil {
			return nil, err
		}
		req.Env = append(req.Env, ev)
	}
	return req, nil
}

func main() {
	var (
		atespace       = flag.String("atespace", "default", "atespace of the session")
		agent          = flag.String("agent", "", "agent harness to run (agy, claude, or codex; default: agy)")
		gateway        = flag.String("gateway", "", "optional Gateway name for the session")
		workspace      = flag.String("workspace", "", "optional Workspace name to attach to the session")
		cpu            = flag.String("cpu", "", "optional CPU limit for the session sandbox (e.g. 2 or 500m)")
		memory         = flag.String("memory", "", "optional memory limit for the session sandbox (e.g. 4Gi)")
		dropAllCaps    = flag.Bool("drop-all-caps", false, "drop all Linux capabilities in the session sandbox")
		permissionMode = flag.String("permission-mode", "ask", "tool permission mode (ask, accept-edits, or bypass)")
		prompt         = flag.String("prompt", defaultPrompt, "prompt to send to the agent")
		keepSession    = flag.Bool("keep-session", false, "keep the session and backing Task alive on exit instead of deleting them")
		kubeCtx        = flag.String("context", "", "kubeconfig context (default: current context)")
		serverURL      = flag.String("server", "", "ax-server address, such as http://127.0.0.1:8080, instead of a port-forward")
		imageVolumes   stringSliceFlag
		envVars        stringSliceFlag
		followups      stringSliceFlag
	)
	flag.Var(&imageVolumes, "image-volume", "repeatable read-only OCI image volume mount (name=image:mountPath)")
	flag.Var(&envVars, "env", "repeatable non-secret environment variable (K=V)")
	flag.Var(&followups, "followup", "optional follow-up prompt(s) sent in subsequent turns on the same session")
	flag.Parse()
	log.SetFlags(0)

	permMode, err := parsePermissionMode(*permissionMode)
	if err != nil {
		log.Fatal(err)
	}
	createReq, err := buildCreateSessionRequest(sessionConfig{
		atespace:       *atespace,
		agent:          *agent,
		gateway:        *gateway,
		workspace:      *workspace,
		cpu:            *cpu,
		memory:         *memory,
		dropAllCaps:    *dropAllCaps,
		imageVolumes:   imageVolumes,
		envVars:        envVars,
		permissionMode: *permissionMode,
	})
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	_, conn, err := client.Dial(ctx, client.Options{ServerURL: *serverURL, Context: *kubeCtx, FromEnv: true})
	if err != nil {
		log.Fatalf("connecting to ax-server: %v", err)
	}
	defer conn.Close()
	agents := v1alpha1.NewAgentServiceClient(conn)

	session, err := agents.CreateSession(ctx, createReq)
	if err != nil {
		log.Fatalf("creating session: %v", err)
	}
	if *keepSession {
		fmt.Fprintf(os.Stderr, "[session] %s (kept alive on exit)\n", session.GetId())
	} else {
		defer func() {
			if _, err := agents.DeleteSession(context.Background(), &v1alpha1.DeleteSessionRequest{
				Atespace:  *atespace,
				SessionId: session.GetId(),
			}); err != nil {
				log.Printf("deleting session %s: %v", session.GetId(), err)
			}
		}()
	}

	prompts := append([]string{*prompt}, followups...)
	var seq int64
	for i, msg := range prompts {
		if i > 0 {
			fmt.Fprintf(os.Stderr, "\n[turn %d]\n", i+1)
		}
		seq, err = send(ctx, agents, *atespace, session.GetId(), msg, permMode, seq)
		if err != nil {
			log.Printf("error: %v", err)
			return
		}
	}
}

// send sends msg to the session and streams events after sinceSeq until the
// session is idle again, returning the last seen sequence number.
func send(ctx context.Context, client v1alpha1.AgentServiceClient, atespace, sessionID, msg string, permMode v1alpha1.PermissionMode, sinceSeq int64) (int64, error) {
	_, err := client.Send(ctx, &v1alpha1.SendRequest{
		Atespace:       atespace,
		SessionId:      sessionID,
		Input:          &v1alpha1.InputEvent{Text: msg},
		PermissionMode: permMode,
	})
	if err != nil {
		return sinceSeq, err
	}

	// Follow the session until it is idle again. The stream itself goes on
	// until the session is deleted, so stop it then.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := client.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{
		Atespace:  atespace,
		SessionId: sessionID,
		SinceSeq:  sinceSeq,
	})
	if err != nil {
		return sinceSeq, err
	}
	lastSeq := sinceSeq
	for {
		ev, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return lastSeq, errors.New("the session was closed")
		}
		if err != nil {
			return lastSeq, err
		}
		if ev.GetSeq() > lastSeq {
			lastSeq = ev.GetSeq()
		}
		switch t := ev.GetType().(type) {
		case *v1alpha1.Event_Output:
			fmt.Print(t.Output.GetText())
		case *v1alpha1.Event_ToolUse:
			fmt.Fprintf(os.Stderr, "\n[tool] %s: %s\n", t.ToolUse.GetTool(), t.ToolUse.GetText())
		case *v1alpha1.Event_PermissionRequest:
			req := t.PermissionRequest.GetRequest()
			fmt.Fprintf(os.Stderr, "[approval] %s: %s\n", req.GetTool(), req.GetTitle())
			if _, err := client.AnswerPermission(ctx, &v1alpha1.AnswerPermissionRequest{
				Atespace:  atespace,
				SessionId: sessionID,
				Id:        req.GetId(),
				Decision:  v1alpha1.PermissionDecision_PERMISSION_DECISION_ALLOW,
			}); err != nil {
				return lastSeq, fmt.Errorf("answering permission %s: %w", req.GetId(), err)
			}
		case *v1alpha1.Event_State:
			if t.State.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE {
				fmt.Println()
				if msg := t.State.GetError(); msg != "" {
					return lastSeq, fmt.Errorf("input: %s", msg)
				}
				return lastSeq, nil
			}
		}
	}
}
