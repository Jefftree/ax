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

package substrate

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/install/executil"
	"gopkg.in/yaml.v3"
)

func TestEmbeddedManifestsMatchGoModVersion(t *testing.T) {
	goModBytes, err := os.ReadFile(filepath.Join("..", "..", "..", "go.mod"))
	if err != nil {
		t.Fatalf("reading go.mod: %v", err)
	}
	re := regexp.MustCompile(`(?m)^\s*go\.ate\.dev/substrate\s+(\S+)`)
	m := re.FindSubmatch(goModBytes)
	if len(m) < 2 {
		t.Fatalf("could not find go.ate.dev/substrate in go.mod")
	}
	want := string(m[1])
	got := EmbeddedVersion()
	if got != want {
		t.Fatalf("embedded Substrate manifests version = %q, go.mod wants %q; run ./hack/sync-substrate-manifests.sh", got, want)
	}
}

func TestEmbeddedManifestsContainNoUnresolvedPlaceholders(t *testing.T) {
	entries, err := embeddedManifests.ReadDir("manifests")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	yamlCount := 0
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".yaml") {
			continue
		}
		yamlCount++
		raw, err := embeddedManifests.ReadFile("manifests/" + e.Name())
		if err != nil {
			t.Fatalf("ReadFile %s: %v", e.Name(), err)
		}
		s := string(raw)
		for _, bad := range []string{"ko://go.ate.dev/substrate", "${ENVOY_DATAPLANE_IMAGE}", "#ATE_EGRESS_INJECT_FLAGS"} {
			if strings.Contains(s, bad) {
				t.Fatalf("manifest %s still contains unresolved %q", e.Name(), bad)
			}
		}
	}
	if yamlCount != 8 {
		t.Fatalf("expected 8 embedded YAML bundles, got %d", yamlCount)
	}
}

func TestLocalRegistryEndpoint(t *testing.T) {
	// The embedded manifests name the registry as <host>:<port>.
	endpoint, err := LocalRegistryEndpoint()
	if err != nil {
		t.Fatalf("LocalRegistryEndpoint: %v", err)
	}
	if host, port, err := net.SplitHostPort(endpoint); err != nil || host == "" || port == "" {
		t.Fatalf("LocalRegistryEndpoint() = %q, want <host>:<port> (error: %v)", endpoint, err)
	}

	manifest := func(daemonSet string, args ...string) []byte {
		var b strings.Builder
		fmt.Fprintf(&b, "kind: Deployment\nmetadata:\n  name: atelet\n---\nkind: DaemonSet\nmetadata:\n  name: %s\n", daemonSet)
		b.WriteString("spec:\n  template:\n    spec:\n      containers:\n      - name: atelet\n        args:\n")
		for _, arg := range args {
			fmt.Fprintf(&b, "        - %s\n", arg)
		}
		return []byte(b.String())
	}
	for _, tc := range []struct {
		name     string
		manifest []byte
		want     string
	}{
		{name: "flag set", manifest: manifest("atelet", "--log-level=debug", "--localhost-registry-replacement=my-registry:5000"), want: "my-registry:5000"},
		{name: "flag not set", manifest: manifest("atelet", "--log-level=debug")},
		{name: "flag on another DaemonSet", manifest: manifest("other", "--localhost-registry-replacement=my-registry:5000")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := localRegistryEndpoint(tc.manifest)
			if err != nil || got != tc.want {
				t.Errorf("localRegistryEndpoint() = %q, %v, want %q", got, err, tc.want)
			}
		})
	}
}

func TestRenderSystemBundleStampsAuthzAndEnvHash(t *testing.T) {
	raw, err := embeddedManifests.ReadFile("manifests/05-ate-system.yaml")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	rendered, err := RenderSystemBundle(raw, "deadbeef1234", "ax-custom")
	if err != nil {
		t.Fatalf("RenderSystemBundle: %v", err)
	}
	s := string(rendered)
	for _, want := range []string{
		"ate.dev/env-hash: deadbeef1234",
		"--authz-bootstrap-owners=system:serviceaccount:ate-system:ate-client,system:serviceaccount:ax-custom:ax-server",
		"--ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/ax-custom/sa/ax-server",
	} {
		if !strings.Contains(s, want) {
			t.Fatalf("expected %q in rendered system bundle", want)
		}
	}
	if strings.Contains(s, "replicas: 2") {
		t.Fatalf("expected local system bundle to scale multi-replica control-plane Deployments down to 1 replica")
	}
}

// funcRunner fakes kubectl with a function, and records the commands safely
// across concurrent goroutines.
type funcRunner struct {
	mu     sync.Mutex
	calls  []string
	run    func(cmd, stdin string) (executil.Result, error)
	runCtx func(ctx context.Context, cmd, stdin string) (executil.Result, error)
}

func (f *funcRunner) LookPath(file string) (string, error) { return "/usr/bin/" + file, nil }

func (f *funcRunner) Run(ctx context.Context, spec executil.Spec) (executil.Result, error) {
	cmd := strings.Join(spec.Args, " ")
	f.mu.Lock()
	f.calls = append(f.calls, cmd)
	f.mu.Unlock()
	var stdin []byte
	if spec.Stdin != nil {
		stdin, _ = io.ReadAll(spec.Stdin)
	}
	if f.runCtx != nil {
		return f.runCtx(ctx, cmd, string(stdin))
	}
	return f.run(cmd, string(stdin))
}

// envoyLivenessProbe decodes manifest and returns the livenessProbe of the
// envoy container on Deployment name.
func envoyLivenessProbe(t *testing.T, manifest []byte, name string) map[string]any {
	t.Helper()
	dec := yaml.NewDecoder(bytes.NewReader(manifest))
	for {
		var doc map[string]any
		err := dec.Decode(&doc)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("decoding manifest: %v", err)
		}
		meta, _ := doc["metadata"].(map[string]any)
		if doc["kind"] != "Deployment" || meta["name"] != name {
			continue
		}
		spec, _ := doc["spec"].(map[string]any)
		tmpl, _ := spec["template"].(map[string]any)
		podSpec, _ := tmpl["spec"].(map[string]any)
		containers, _ := podSpec["containers"].([]any)
		for _, c := range containers {
			cm, _ := c.(map[string]any)
			if cm["name"] == "envoy" {
				probe, _ := cm["livenessProbe"].(map[string]any)
				return probe
			}
		}
	}
	t.Fatalf("Deployment %q or its envoy container not found", name)
	return nil
}

// https://github.com/google/ax/issues/697: RenderSystemBundle and
// RenderEgressBundle stamp a livenessProbe on /ready (port envoy-metrics) onto
// the envoy sidecar of atenet-router and atenet-egress, without clobbering one
// if upstream already defines it.
func TestRenderBundlesAddEnvoyLivenessProbe(t *testing.T) {
	rawSystem, err := embeddedManifests.ReadFile("manifests/05-ate-system.yaml")
	if err != nil {
		t.Fatalf("ReadFile 05-ate-system.yaml: %v", err)
	}
	renderedSystem, err := RenderSystemBundle(rawSystem, "deadbeef1234", "ax-system")
	if err != nil {
		t.Fatalf("RenderSystemBundle: %v", err)
	}

	rawEgress, err := embeddedManifests.ReadFile("manifests/07-atenet-egress.yaml")
	if err != nil {
		t.Fatalf("ReadFile 07-atenet-egress.yaml: %v", err)
	}
	renderedEgress, err := RenderEgressBundle(rawEgress)
	if err != nil {
		t.Fatalf("RenderEgressBundle: %v", err)
	}

	for _, tc := range []struct {
		name     string
		manifest []byte
	}{
		{name: "atenet-router", manifest: renderedSystem},
		{name: "atenet-egress", manifest: renderedEgress},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe := envoyLivenessProbe(t, tc.manifest, tc.name)
			if probe == nil {
				t.Fatalf("envoy container on %s has no livenessProbe", tc.name)
			}
			httpGet, _ := probe["httpGet"].(map[string]any)
			if httpGet["path"] != "/ready" || httpGet["port"] != "envoy-metrics" {
				t.Errorf("httpGet = %v, want path=/ready port=envoy-metrics", httpGet)
			}
			if probe["initialDelaySeconds"] != 30 || probe["periodSeconds"] != 10 || probe["failureThreshold"] != 6 {
				t.Errorf("probe thresholds = %v, want initialDelaySeconds=30 periodSeconds=10 failureThreshold=6", probe)
			}
		})
	}

	// An upstream manifest that already defines a livenessProbe keeps its own.
	const customEgress = `apiVersion: apps/v1
kind: Deployment
metadata:
  name: atenet-egress
spec:
  template:
    spec:
      containers:
      - name: envoy
        livenessProbe:
          httpGet:
            path: /custom
            port: envoy-metrics
          periodSeconds: 20
`
	kept, err := RenderEgressBundle([]byte(customEgress))
	if err != nil {
		t.Fatalf("RenderEgressBundle(custom): %v", err)
	}
	probe := envoyLivenessProbe(t, kept, "atenet-egress")
	httpGet, _ := probe["httpGet"].(map[string]any)
	if httpGet["path"] != "/custom" || probe["periodSeconds"] != 20 {
		t.Errorf("existing livenessProbe was overwritten: got %v", probe)
	}
}

// https://github.com/google/ax/issues/697: alreadyHealthy looked at
// atenet-router but not at atenet-egress, whose envoy container gets stuck
// the same way, and reported the cluster healthy.
func TestAlreadyHealthyRequiresEveryWorkload(t *testing.T) {
	healthy := func(unready string) bool {
		r := &funcRunner{run: func(cmd, _ string) (executil.Result, error) {
			switch {
			case strings.Contains(cmd, "get namespace"):
				return executil.Result{Stdout: "v1.2.3"}, nil
			case strings.Contains(cmd, "get deployment ax-workers"):
				return executil.Result{Stdout: "1"}, nil
			case unready != "" && strings.Contains(cmd, "wait --for=condition=Ready") && strings.Contains(cmd, unready):
				return executil.Result{}, fmt.Errorf("timed out waiting for the condition on %s", unready)
			}
			return executil.Result{}, nil
		}}
		k := &kubeHelper{runner: r, kubectl: "kubectl", context: "ax-local"}
		return k.alreadyHealthy(context.Background(), "v1.2.3", 1)
	}
	if !healthy("") {
		t.Fatal("alreadyHealthy = false with every pod Ready")
	}
	for _, unready := range []string{
		"pod/postgres-0",
		"app=podcertificate-controller",
		"app=ate-api-server",
		"app=ate-idp-server",
		"app=ate-controller",
		"app=atenet-router",
		"app=atenet-egress",
		"app=k8s-credential-provider",
		"app=atelet",
		"ate.dev/worker-pool=ax-workers",
	} {
		if healthy(unready) {
			t.Errorf("alreadyHealthy = true while %s is not Ready", unready)
		}
	}
}

// https://github.com/google/ax/issues/850: Bootstrap applied the manifests
// again on a cluster that another Substrate version had installed, and
// Kubernetes refuses an apply that changes the pod template of an existing Job.
func TestBootstrapDeletesJobsBeforeApply(t *testing.T) {
	deleteJob := regexp.MustCompile(`-n (\S+) delete job (\S+)`)
	deleted := map[string]bool{}
	r := &funcRunner{run: func(cmd, stdin string) (executil.Result, error) {
		if m := deleteJob.FindStringSubmatch(cmd); m != nil {
			deleted[m[1]+"/"+m[2]] = true
		}
		dec := yaml.NewDecoder(strings.NewReader(stdin))
		for {
			var doc struct {
				Kind     string
				Metadata struct{ Namespace, Name string }
			}
			if dec.Decode(&doc) != nil {
				break
			}
			if doc.Kind == "Job" && !deleted[doc.Metadata.Namespace+"/"+doc.Metadata.Name] {
				return executil.Result{}, fmt.Errorf("the Job %q is invalid: spec.template: field is immutable", doc.Metadata.Name)
			}
		}
		return executil.Result{}, nil
	}}
	if err := Bootstrap(context.Background(), BootstrapOptions{KubeContext: "ax-local", Runner: r}); err != nil {
		t.Fatalf("Bootstrap on a cluster that has Substrate's Jobs: %v", err)
	}
}

func parseYAMLDocs(raw []byte) ([]map[string]any, error) {
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	var docs []map[string]any
	for {
		var doc map[string]any
		err := dec.Decode(&doc)
		if err == io.EOF {
			return docs, nil
		}
		if err != nil {
			return nil, fmt.Errorf("decoding YAML: %w", err)
		}
		if len(doc) == 0 {
			continue
		}
		docs = append(docs, doc)
	}
}

func docKey(doc map[string]any) string {
	kind, _ := doc["kind"].(string)
	meta, _ := doc["metadata"].(map[string]any)
	ns, _ := meta["namespace"].(string)
	name, _ := meta["name"].(string)
	return kind + "/" + ns + "/" + name
}

func TestRenderSystemBundleSplitPreservesAllDocuments(t *testing.T) {
	raw, err := embeddedManifests.ReadFile("manifests/05-ate-system.yaml")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	full, err := RenderSystemBundle(raw, "deadbeef1234", "ax-custom")
	if err != nil {
		t.Fatalf("RenderSystemBundle: %v", err)
	}
	base, api, err := renderSystemBundleSplit(raw, "deadbeef1234", "ax-custom")
	if err != nil {
		t.Fatalf("renderSystemBundleSplit: %v", err)
	}

	fullDocs, err := parseYAMLDocs(full)
	if err != nil {
		t.Fatal(err)
	}
	baseDocs, err := parseYAMLDocs(base)
	if err != nil {
		t.Fatal(err)
	}
	apiDocs, err := parseYAMLDocs(api)
	if err != nil {
		t.Fatal(err)
	}
	if len(apiDocs) != 1 || docKey(apiDocs[0]) != "Deployment/ate-system/ate-api-server" {
		t.Fatalf("apiDocs = %d docs, want only Deployment/ate-system/ate-api-server", len(apiDocs))
	}
	if len(baseDocs)+len(apiDocs) != len(fullDocs) {
		t.Fatalf("split doc count %d + %d != full %d", len(baseDocs), len(apiDocs), len(fullDocs))
	}

	var baseIdx int
	for i, want := range fullDocs {
		if docKey(want) == "Deployment/ate-system/ate-api-server" {
			if !reflect.DeepEqual(apiDocs[0], want) {
				t.Errorf("apiDocs[0] differs from fullDocs[%d]", i)
			}
			continue
		}
		if !reflect.DeepEqual(baseDocs[baseIdx], want) {
			t.Errorf("baseDocs[%d] (%s) differs from fullDocs[%d] (%s)", baseIdx, docKey(baseDocs[baseIdx]), i, docKey(want))
		}
		baseIdx++
	}
	if baseIdx != len(baseDocs) {
		t.Fatalf("baseIdx = %d, want %d", baseIdx, len(baseDocs))
	}
}

func TestBootstrapParallelRolloutOrdering(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var (
		mu                  sync.Mutex
		applied             = map[string]bool{}
		podcertRolledOut    bool
		pgRolledOut         bool
		pgRolesDone         bool
		apiServerRolledOut  bool
		ateletRolledOut     bool
		ateletRolloutCalled = make(chan struct{})
		ateletOnce          sync.Once
	)
	prePodcertWait := map[string]bool{
		"SandboxConfig/gvisor-default":                       true,
		"Secret/actor-id-jwt-pool":                           true,
		"Secret/actor-id-ca-pool":                            true,
		"Secret/actor-id-ca-certs":                           true,
		"Secret/egress-mitm-ca-pool":                         true,
		"Secret/ate-api-server-secret-envvars":               true,
		"ConfigMap/k8s-credential-provider-namespace-policy": true,
	}
	prePGRollout := map[string]bool{
		"StatefulSet/postgres":               true,
		"Deployment/ate-idp-server":          true,
		"Deployment/k8s-credential-provider": true,
		"Deployment/atenet-egress":           true,
	}

	r := &funcRunner{runCtx: func(ctx context.Context, cmd, stdin string) (executil.Result, error) {
		switch {
		case strings.Contains(cmd, "get namespace ate-system"):
			return executil.Result{Stdout: ""}, nil
		case strings.Contains(cmd, "get secret actor-id-ca-pool -o jsonpath"):
			return executil.Result{Stdout: "Y2VydA=="}, nil
		case strings.Contains(cmd, "get secret ") || strings.Contains(cmd, "get configmap "):
			return executil.Result{Stderr: "NotFound"}, fmt.Errorf("exit status 1")
		case strings.Contains(cmd, "get --raw /.well-known/openid-configuration"):
			return executil.Result{Stdout: `{"issuer":"https://kubernetes.default.svc"}`}, nil
		case strings.Contains(cmd, "rollout status deployment/podcertificate-controller"):
			mu.Lock()
			defer mu.Unlock()
			for key := range prePodcertWait {
				if !applied[key] {
					return executil.Result{}, fmt.Errorf("%s not applied before podcertificate-controller rollout wait", key)
				}
			}
			podcertRolledOut = true
		case strings.Contains(cmd, "rollout status daemonset/atelet"):
			ateletOnce.Do(func() { close(ateletRolloutCalled) })
			mu.Lock()
			ateletRolledOut = true
			mu.Unlock()
		case strings.Contains(cmd, "rollout status statefulset/postgres"):
			select {
			case <-ateletRolloutCalled:
			case <-ctx.Done():
				return executil.Result{}, fmt.Errorf("daemonset/atelet rollout did not overlap with statefulset/postgres: %w", ctx.Err())
			}
			mu.Lock()
			defer mu.Unlock()
			for key := range prePGRollout {
				if !applied[key] {
					return executil.Result{}, fmt.Errorf("%s not applied before statefulset/postgres rollout wait", key)
				}
			}
			pgRolledOut = true
		case strings.Contains(cmd, "exec -i postgres-0 -c postgres -- psql"):
			mu.Lock()
			defer mu.Unlock()
			if !pgRolledOut {
				return executil.Result{}, fmt.Errorf("psql ran before statefulset/postgres rolled out")
			}
			pgRolesDone = true
		case strings.Contains(cmd, "rollout status deployment/ate-api-server"):
			mu.Lock()
			defer mu.Unlock()
			if !applied["Deployment/ate-api-server"] {
				return executil.Result{}, fmt.Errorf("waited for ate-api-server rollout before applying it")
			}
			apiServerRolledOut = true
		case strings.Contains(cmd, "apply"):
			docs, err := parseYAMLDocs([]byte(stdin))
			if err != nil {
				return executil.Result{}, err
			}
			mu.Lock()
			defer mu.Unlock()
			for _, doc := range docs {
				kind, _ := doc["kind"].(string)
				meta, _ := doc["metadata"].(map[string]any)
				name, _ := meta["name"].(string)
				key := kind + "/" + name
				switch {
				case prePodcertWait[key]:
					if !applied["Deployment/podcertificate-controller"] || podcertRolledOut {
						return executil.Result{}, fmt.Errorf("%s applied outside podcert boot window", key)
					}
				case prePGRollout[key]:
					if !podcertRolledOut {
						return executil.Result{}, fmt.Errorf("%s applied before podcertificate-controller rolled out", key)
					}
				case key == "Deployment/ate-api-server":
					if !pgRolledOut || !pgRolesDone {
						return executil.Result{}, fmt.Errorf("ate-api-server applied before postgres rollout+roles (pgRolledOut=%v pgRolesDone=%v)", pgRolledOut, pgRolesDone)
					}
				case key == "WorkerPool/ax-workers":
					if !apiServerRolledOut || !ateletRolledOut {
						return executil.Result{}, fmt.Errorf("WorkerPool applied early (apiServerRolledOut=%v ateletRolledOut=%v)", apiServerRolledOut, ateletRolledOut)
					}
				}
				applied[key] = true
			}
		}
		return executil.Result{}, nil
	}}

	var out bytes.Buffer
	if err := Bootstrap(ctx, BootstrapOptions{KubeContext: "ax-local", Runner: r, Out: &out}); err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	if !applied["Deployment/ate-api-server"] || !applied["WorkerPool/ax-workers"] {
		t.Fatalf("missing applies: apiServer=%v workerPool=%v", applied["Deployment/ate-api-server"], applied["WorkerPool/ax-workers"])
	}
}

func TestBootstrapCancelsSiblingRolloutsOnPostgresFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	routerStarted := make(chan struct{})
	var routerOnce sync.Once
	routerCancelled := make(chan struct{})
	var apiServerOrWorkerApplied atomic.Bool

	r := &funcRunner{runCtx: func(ctx context.Context, cmd, stdin string) (executil.Result, error) {
		switch {
		case strings.Contains(cmd, "get namespace ate-system"):
			return executil.Result{Stdout: ""}, nil
		case strings.Contains(cmd, "rollout status deployment/atenet-router"):
			routerOnce.Do(func() { close(routerStarted) })
			<-ctx.Done()
			close(routerCancelled)
			return executil.Result{}, ctx.Err()
		case strings.Contains(cmd, "rollout status statefulset/postgres"):
			select {
			case <-routerStarted:
			case <-ctx.Done():
				return executil.Result{}, ctx.Err()
			}
			return executil.Result{}, fmt.Errorf("postgres boom")
		case strings.Contains(cmd, "apply"):
			docs, err := parseYAMLDocs([]byte(stdin))
			if err != nil {
				return executil.Result{}, err
			}
			for _, doc := range docs {
				switch docKey(doc) {
				case "Deployment/ate-system/ate-api-server", "WorkerPool/ate-workers/ax-workers":
					apiServerOrWorkerApplied.Store(true)
				}
			}
		}
		return executil.Result{}, nil
	}}

	err := Bootstrap(ctx, BootstrapOptions{KubeContext: "ax-local", Runner: r})
	if err == nil || !strings.Contains(err.Error(), "postgres boom") {
		t.Fatalf("Bootstrap error = %v, want postgres boom", err)
	}
	select {
	case <-routerCancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("sibling atenet-router rollout was not cancelled after postgres failure")
	}
	if apiServerOrWorkerApplied.Load() {
		t.Fatal("ate-api-server or WorkerPool applied despite postgres failure")
	}
}
