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

//go:build linux

package runner

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	// prSetChildSubreaper is Linux's PR_SET_CHILD_SUBREAPER prctl option.
	prSetChildSubreaper = 36

	envInitHelper      = "AX_TEST_INIT_HELPER"
	envChildRole       = "AX_TEST_CHILD_ROLE"
	envSubreaperPID    = "AX_TEST_SUBREAPER_PID"
	envWorkDir         = "AX_TEST_WORK_DIR"
	envWantZombies     = "AX_TEST_WANT_ZOMBIES"
	envOrphanCount     = "AX_TEST_ORPHAN_COUNT"
	envOrphanIndex     = "AX_TEST_ORPHAN_INDEX"
	envExitCode        = "AX_TEST_EXIT_CODE"
	envPassthroughTest = "AX_TEST_PASSTHROUGH"
)

// TestSuperviseHelper acts as the subprocess entrypoint for Linux subreaper
// tests so they run in an isolated process without affecting go test's own
// child reaping.
func TestSuperviseHelper(t *testing.T) {
	role := os.Getenv(envInitHelper)
	if role == "" {
		return
	}

	switch role {
	case "reaper-parent", "plain-parent":
		if _, _, errno := syscall.Syscall(syscall.SYS_PRCTL, prSetChildSubreaper, 1, 0); errno != 0 {
			fmt.Fprintf(os.Stderr, "prctl(PR_SET_CHILD_SUBREAPER): %v\n", errno)
			os.Exit(98)
		}
		exe, err := os.Executable()
		if err != nil {
			fmt.Fprintf(os.Stderr, "os.Executable: %v\n", err)
			os.Exit(98)
		}
		childEnv := withEnv(os.Environ(),
			envInitHelper+"="+os.Getenv(envChildRole),
			fmt.Sprintf("%s=%d", envSubreaperPID, os.Getpid()),
		)
		args := []string{exe, "-test.run=^TestSuperviseHelper$"}
		if role == "reaper-parent" {
			code, err := superviseChild(exe, args, childEnv)
			if err != nil {
				fmt.Fprintf(os.Stderr, "superviseChild: %v\n", err)
				os.Exit(99)
			}
			os.Exit(code)
		}
		cmd := exec.Command(exe, args[1:]...)
		cmd.Env = childEnv
		cmd.Stdin = os.Stdin
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		err = cmd.Run()
		if err != nil {
			var exitErr *exec.ExitError
			if errors.As(err, &exitErr) {
				os.Exit(exitErr.ExitCode())
			}
			fmt.Fprintf(os.Stderr, "plain child run: %v\n", err)
			os.Exit(99)
		}
		os.Exit(0)

	case "orphan-spawner":
		os.Exit(runOrphanSpawner())

	case "middle-spawner":
		os.Exit(runMiddleSpawner())

	case "orphan-leaf":
		os.Exit(runOrphanLeaf())

	case "signal-child":
		ch := make(chan os.Signal, 8)
		signal.Notify(ch, syscall.SIGUSR1, syscall.SIGTERM)
		fmt.Println("ready")
		for sig := range ch {
			switch sig {
			case syscall.SIGUSR1:
				fmt.Println("got SIGUSR1")
			case syscall.SIGTERM:
				fmt.Println("got SIGTERM")
				os.Exit(19)
			}
		}

	case "sleep-child":
		fmt.Println(os.Getpid())
		select {}

	case "fast-exit":
		in, _ := io.ReadAll(os.Stdin)
		fmt.Printf("stdin=%s env=%s\n", strings.TrimSpace(string(in)), os.Getenv(envPassthroughTest))
		code, _ := strconv.Atoi(os.Getenv(envExitCode))
		os.Exit(code)

	default:
		fmt.Fprintf(os.Stderr, "unknown helper role %q\n", role)
		os.Exit(97)
	}
}

func runOrphanSpawner() int {
	subreaperPID, err := strconv.Atoi(os.Getenv(envSubreaperPID))
	if err != nil || subreaperPID <= 0 {
		fmt.Fprintf(os.Stderr, "invalid %s=%q\n", envSubreaperPID, os.Getenv(envSubreaperPID))
		return 90
	}
	workDir := os.Getenv(envWorkDir)
	wantZombies := os.Getenv(envWantZombies) == "1"
	orphanCount, _ := strconv.Atoi(os.Getenv(envOrphanCount))
	exitCode, _ := strconv.Atoi(os.Getenv(envExitCode))

	exe, err := os.Executable()
	if err != nil {
		fmt.Fprintf(os.Stderr, "os.Executable: %v\n", err)
		return 90
	}

	// Start an intermediate child and wait on it via exec.Cmd.Run to verify the
	// supervisor never steals exit statuses of direct children of the runner.
	mid := exec.Command(exe, "-test.run=^TestSuperviseHelper$")
	mid.Env = withEnv(os.Environ(), envInitHelper+"=middle-spawner")
	mid.Stderr = os.Stderr
	err = mid.Run()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 7 {
		fmt.Fprintf(os.Stderr, "middle child exit = (%v), want exit code 7\n", err)
		return 91
	}

	raw, err := os.ReadFile(filepath.Join(workDir, "pids.txt"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "reading orphan pids: %v\n", err)
		return 91
	}
	var orphanPIDs []int
	for line := range strings.SplitSeq(strings.TrimSpace(string(raw)), "\n") {
		if line == "" {
			continue
		}
		pid, err := strconv.Atoi(line)
		if err != nil {
			fmt.Fprintf(os.Stderr, "parsing pid %q: %v\n", line, err)
			return 91
		}
		orphanPIDs = append(orphanPIDs, pid)
	}
	if len(orphanPIDs) != orphanCount {
		fmt.Fprintf(os.Stderr, "got %d orphan pids, want %d\n", len(orphanPIDs), orphanCount)
		return 91
	}

	// Wait until every orphan has observed reparenting to subreaperPID and exited.
	deadline := time.Now().Add(5 * time.Second)
	for {
		allDone := true
		for i := range orphanCount {
			if _, err := os.Stat(filepath.Join(workDir, fmt.Sprintf("done-%d", i))); err != nil {
				allDone = false
				break
			}
		}
		if allDone {
			break
		}
		if time.Now().After(deadline) {
			fmt.Fprintln(os.Stderr, "timed out waiting for orphans to observe reparenting and exit")
			return 92
		}
		time.Sleep(10 * time.Millisecond)
	}

	if wantZombies {
		// Control case (without reaper): all orphans must become zombies under subreaperPID.
		for {
			zombies := 0
			for _, pid := range orphanPIDs {
				if isChildZombie(pid, subreaperPID) {
					zombies++
				}
			}
			if zombies == orphanCount {
				return exitCode
			}
			if time.Now().After(deadline) {
				fmt.Fprintf(os.Stderr, "without reaper: observed %d/%d zombies under subreaper %d\n", zombies, orphanCount, subreaperPID)
				return 93
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	// With reaper: every orphan must be reaped while this child is still running.
	for {
		remaining := 0
		for _, pid := range orphanPIDs {
			if isChildOf(pid, subreaperPID) {
				remaining++
			}
		}
		if remaining == 0 && countZombiesOf(subreaperPID) == 0 {
			return exitCode
		}
		if time.Now().After(deadline) {
			fmt.Fprintf(os.Stderr, "with reaper: %d tracked orphans still attached, %d zombies under subreaper %d\n",
				remaining, countZombiesOf(subreaperPID), subreaperPID)
			return 94
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func runMiddleSpawner() int {
	workDir := os.Getenv(envWorkDir)
	orphanCount, _ := strconv.Atoi(os.Getenv(envOrphanCount))
	exe, err := os.Executable()
	if err != nil {
		fmt.Fprintf(os.Stderr, "os.Executable: %v\n", err)
		return 95
	}

	var pids strings.Builder
	for i := range orphanCount {
		cmd := exec.Command(exe, "-test.run=^TestSuperviseHelper$")
		cmd.Env = withEnv(os.Environ(),
			envInitHelper+"=orphan-leaf",
			fmt.Sprintf("%s=%d", envOrphanIndex, i),
		)
		if err := cmd.Start(); err != nil {
			fmt.Fprintf(os.Stderr, "starting orphan %d: %v\n", i, err)
			return 95
		}
		fmt.Fprintf(&pids, "%d\n", cmd.Process.Pid)
		_ = cmd.Process.Release()
	}
	if err := os.WriteFile(filepath.Join(workDir, "pids.txt"), []byte(pids.String()), 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "writing pids.txt: %v\n", err)
		return 95
	}
	return 7
}

func runOrphanLeaf() int {
	subreaperPID, _ := strconv.Atoi(os.Getenv(envSubreaperPID))
	workDir := os.Getenv(envWorkDir)
	idx := os.Getenv(envOrphanIndex)

	deadline := time.Now().Add(5 * time.Second)
	for os.Getppid() != subreaperPID {
		if time.Now().After(deadline) {
			return 96
		}
		time.Sleep(5 * time.Millisecond)
	}
	_ = os.WriteFile(filepath.Join(workDir, "done-"+idx), []byte("ok\n"), 0o644)
	return 0
}

func readProcStateAndPPid(pid int) (state string, ppid int, ok bool) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return "", 0, false
	}
	var gotState, gotPPid bool
	for line := range strings.SplitSeq(string(data), "\n") {
		if v, found := strings.CutPrefix(line, "State:"); found {
			state = strings.TrimSpace(v)
			gotState = true
		} else if v, found := strings.CutPrefix(line, "PPid:"); found {
			if p, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
				ppid = p
				gotPPid = true
			}
		}
		if gotState && gotPPid {
			return state, ppid, true
		}
	}
	return "", 0, false
}

func isChildOf(pid, parentPID int) bool {
	_, ppid, ok := readProcStateAndPPid(pid)
	return ok && ppid == parentPID
}

func isChildZombie(pid, parentPID int) bool {
	state, ppid, ok := readProcStateAndPPid(pid)
	return ok && ppid == parentPID && strings.HasPrefix(state, "Z")
}

func countZombiesOf(parentPID int) int {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0
	}
	zombies := 0
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		if isChildZombie(pid, parentPID) {
			zombies++
		}
	}
	return zombies
}

func withEnv(base []string, overrides ...string) []string {
	overrideKeys := make(map[string]struct{}, len(overrides))
	for _, kv := range overrides {
		if k, _, ok := strings.Cut(kv, "="); ok {
			overrideKeys[k] = struct{}{}
		}
	}
	out := make([]string, 0, len(base)+len(overrides))
	for _, kv := range base {
		if k, _, ok := strings.Cut(kv, "="); ok {
			if _, drop := overrideKeys[k]; drop {
				continue
			}
		}
		out = append(out, kv)
	}
	return append(out, overrides...)
}

func helperCommand(t *testing.T, extraEnv ...string) *exec.Cmd {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	cmd := exec.Command(exe, "-test.run=^TestSuperviseHelper$")
	cmd.Env = withEnv(os.Environ(), extraEnv...)
	return cmd
}

func TestSupervisePID1_NoOpWhenNotPID1(t *testing.T) {
	if os.Getpid() == 1 {
		t.Skip("running as PID 1")
	}
	if err := SupervisePID1(); err != nil {
		t.Fatalf("SupervisePID1() = %v, want nil", err)
	}
}

func TestWaitStatusExitCode(t *testing.T) {
	tests := []struct {
		name string
		ws   syscall.WaitStatus
		want int
	}{
		{name: "exit 0", ws: syscall.WaitStatus(0 << 8), want: 0},
		{name: "exit 42", ws: syscall.WaitStatus(42 << 8), want: 42},
		{name: "SIGKILL", ws: syscall.WaitStatus(syscall.SIGKILL), want: 128 + int(syscall.SIGKILL)},
		{name: "SIGTERM", ws: syscall.WaitStatus(syscall.SIGTERM), want: 128 + int(syscall.SIGTERM)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := waitStatusExitCode(tc.ws); got != tc.want {
				t.Errorf("waitStatusExitCode(%#x) = %d, want %d", uint32(tc.ws), got, tc.want)
			}
		})
	}
}

func TestSuperviseChild_ReapsOrphans(t *testing.T) {
	// Red-green check in a real PR_SET_CHILD_SUBREAPER process:
	// 1. Without superviseChild, orphaned grandchildren accumulate as zombies.
	// 2. With superviseChild, all orphaned grandchildren are reaped (0 zombies)
	//    while preserving both the runner child's own exec.Cmd.Wait status and
	//    the final child exit code.
	for _, tc := range []struct {
		name        string
		parentRole  string
		wantZombies string
	}{
		{name: "without_reaper_orphans_become_zombies", parentRole: "plain-parent", wantZombies: "1"},
		{name: "with_reaper_orphans_are_reaped", parentRole: "reaper-parent", wantZombies: "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := helperCommand(t,
				envInitHelper+"="+tc.parentRole,
				envChildRole+"=orphan-spawner",
				envWorkDir+"="+t.TempDir(),
				envWantZombies+"="+tc.wantZombies,
				envOrphanCount+"=5",
				envExitCode+"=42",
			)
			out, err := cmd.CombinedOutput()
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.ExitCode() != 42 {
				t.Fatalf("helper exited with (%v), want exit code 42; output:\n%s", err, out)
			}
		})
	}
}

func TestSuperviseChild_ForwardsSignals(t *testing.T) {
	cmd := helperCommand(t,
		envInitHelper+"=reaper-parent",
		envChildRole+"=signal-child",
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	lines := make(chan string, 8)
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			lines <- sc.Text()
		}
		close(lines)
	}()

	waitLine := func(want string) {
		t.Helper()
		select {
		case got, ok := <-lines:
			if !ok {
				t.Fatalf("stdout closed before %q; stderr:\n%s", want, stderr.String())
			}
			if got != want {
				t.Fatalf("got line %q, want %q; stderr:\n%s", got, want, stderr.String())
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for %q; stderr:\n%s", want, stderr.String())
		}
	}

	waitLine("ready")
	if err := cmd.Process.Signal(syscall.SIGUSR1); err != nil {
		t.Fatalf("sending SIGUSR1: %v", err)
	}
	waitLine("got SIGUSR1")

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("sending SIGTERM: %v", err)
	}
	waitLine("got SIGTERM")

	err = cmd.Wait()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 19 {
		t.Fatalf("Wait() = %v, want exit code 19; stderr:\n%s", err, stderr.String())
	}
}

func TestSuperviseChild_SignaledChildExitCode(t *testing.T) {
	t.Run("SIGKILL_exits_137", func(t *testing.T) {
		cmd := helperCommand(t,
			envInitHelper+"=reaper-parent",
			envChildRole+"=sleep-child",
		)
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatalf("StdoutPipe: %v", err)
		}
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}

		pidLine, err := bufio.NewReader(stdout).ReadString('\n')
		if err != nil {
			t.Fatalf("reading child pid: %v; stderr:\n%s", err, stderr.String())
		}
		childPID, err := strconv.Atoi(strings.TrimSpace(pidLine))
		if err != nil {
			t.Fatalf("parsing child pid %q: %v", pidLine, err)
		}

		if err := syscall.Kill(childPID, syscall.SIGKILL); err != nil {
			t.Fatalf("SIGKILL child %d: %v", childPID, err)
		}

		err = cmd.Wait()
		var exitErr *exec.ExitError
		want := 128 + int(syscall.SIGKILL)
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != want {
			t.Fatalf("Wait() = %v, want exit code %d; stderr:\n%s", err, want, stderr.String())
		}
	})

	t.Run("unhandled_SIGTERM_exits_143", func(t *testing.T) {
		cmd := helperCommand(t,
			envInitHelper+"=reaper-parent",
			envChildRole+"=sleep-child",
		)
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatalf("StdoutPipe: %v", err)
		}
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}

		if _, err := bufio.NewReader(stdout).ReadString('\n'); err != nil {
			t.Fatalf("reading child readiness line: %v; stderr:\n%s", err, stderr.String())
		}

		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatalf("sending SIGTERM to supervisor: %v", err)
		}

		err = cmd.Wait()
		var exitErr *exec.ExitError
		want := 128 + int(syscall.SIGTERM)
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != want {
			t.Fatalf("Wait() = %v, want exit code %d; stderr:\n%s", err, want, stderr.String())
		}
	})
}

func TestSuperviseChild_FastExitAndStdioPassthrough(t *testing.T) {
	for i := range 5 {
		wantCode := 0
		if i%2 == 1 {
			wantCode = 23
		}
		cmd := helperCommand(t,
			envInitHelper+"=reaper-parent",
			envChildRole+"=fast-exit",
			fmt.Sprintf("%s=%d", envExitCode, wantCode),
			envPassthroughTest+"=hello-env",
		)
		cmd.Stdin = strings.NewReader("hello-stdin\n")
		out, err := cmd.CombinedOutput()
		if wantCode == 0 {
			if err != nil {
				t.Fatalf("iter %d: unexpected error: %v; output:\n%s", i, err, out)
			}
		} else {
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.ExitCode() != wantCode {
				t.Fatalf("iter %d: got err=%v, want exit code %d; output:\n%s", i, err, wantCode, out)
			}
		}
		if got, want := strings.TrimSpace(string(out)), "stdin=hello-stdin env=hello-env"; got != want {
			t.Fatalf("iter %d: output = %q, want %q", i, got, want)
		}
	}
}
