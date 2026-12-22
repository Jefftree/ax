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
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
)

// forwardedSignals are the termination and control signals forwarded from PID 1
// to the supervised child runner process.
var forwardedSignals = []os.Signal{
	syscall.SIGTERM,
	syscall.SIGINT,
	syscall.SIGHUP,
	syscall.SIGQUIT,
	syscall.SIGUSR1,
	syscall.SIGUSR2,
}

// SupervisePID1 turns the current process into a minimal Linux PID 1 init
// supervisor when invoked as PID 1. It re-executes the current binary as a
// child process with the same arguments, environment, and standard streams,
// forwards termination and control signals to that child, reaps all exited
// children and reparented orphans, and exits with the child's exit code (or
// 128 + signal when terminated by a signal).
//
// Running the runner itself in a child process isolates PID 1's wait4(-1) loop
// from exec.Cmd.Wait calls made by the runner, workspace setup, or guest
// services so exit statuses can never be stolen.
//
// When not running as PID 1 (or on non-Linux platforms), SupervisePID1 is a
// no-op and returns nil immediately. Call it at the start of main before flag
// parsing or other initialization.
func SupervisePID1() error {
	if os.Getpid() != 1 {
		return nil
	}
	exe, err := resolveExecutable()
	if err != nil {
		return err
	}
	code, err := superviseChild(exe, os.Args, os.Environ())
	if err != nil {
		return err
	}
	os.Exit(code)
	return nil
}

func resolveExecutable() (string, error) {
	if exe, err := os.Executable(); err == nil && exe != "" {
		return exe, nil
	}
	if len(os.Args) > 0 && os.Args[0] != "" {
		return os.Args[0], nil
	}
	return "", errors.New("resolving runner executable: os.Executable failed and os.Args[0] is empty")
}

// superviseChild spawns exe as a child process, forwards signals to it, reaps
// all exited children and reparented orphans, and returns the child's exit code
// once the child has exited.
func superviseChild(exe string, args, env []string) (int, error) {
	// Register SIGCHLD and forwarded signals before starting the child so
	// neither an early child exit nor an early shutdown signal can be missed.
	// Using a dedicated 1-buffered channel for SIGCHLD guarantees a burst of
	// other signals cannot drop a reap wakeup, and each wakeup drains every
	// exited child in a WNOHANG loop.
	chldCh := make(chan os.Signal, 1)
	signal.Notify(chldCh, syscall.SIGCHLD)
	defer signal.Stop(chldCh)

	fwdCh := make(chan os.Signal, 32)
	signal.Notify(fwdCh, forwardedSignals...)
	defer signal.Stop(fwdCh)

	var childArgs []string
	if len(args) > 1 {
		childArgs = args[1:]
	}
	cmd := exec.Command(exe, childArgs...)
	if len(args) > 0 {
		cmd.Args = args
	}
	cmd.Env = env
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		return 0, fmt.Errorf("starting child runner %q: %w", exe, err)
	}
	childPID := cmd.Process.Pid
	// Release the *os.Process handle (and any underlying pidfd) because this
	// supervisor reaps children directly via syscall.Wait4 instead of cmd.Wait.
	_ = cmd.Process.Release()

	// Drain once immediately in case the child exited before entering the loop.
	if code, exited := reapChildren(childPID); exited {
		return code, nil
	}

	for {
		select {
		case <-chldCh:
			if code, exited := reapChildren(childPID); exited {
				return code, nil
			}
		case sig := <-fwdCh:
			sysSig, ok := sig.(syscall.Signal)
			if !ok {
				continue
			}
			// childPID cannot be recycled until we reap it, so signaling it
			// before reaping is race-free even if it has just exited.
			if err := syscall.Kill(childPID, sysSig); errors.Is(err, syscall.ESRCH) {
				if code, exited := reapChildren(childPID); exited {
					return code, nil
				}
			}
		}
	}
}

// reapChildren drains all currently exited children via wait4(-1, WNOHANG).
// If childPID is among them, it returns childPID's exit code and true after
// draining any other already-exited zombies.
func reapChildren(childPID int) (exitCode int, childExited bool) {
	for {
		var ws syscall.WaitStatus
		pid, err := syscall.Wait4(-1, &ws, syscall.WNOHANG, nil)
		if err != nil {
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			if errors.Is(err, syscall.ECHILD) && !childExited {
				// Defensive guard against hanging if no children remain.
				return 1, true
			}
			return exitCode, childExited
		}
		if pid <= 0 {
			return exitCode, childExited
		}
		if pid == childPID {
			exitCode = waitStatusExitCode(ws)
			childExited = true
		}
	}
}

func waitStatusExitCode(ws syscall.WaitStatus) int {
	switch {
	case ws.Exited():
		return ws.ExitStatus()
	case ws.Signaled():
		return 128 + int(ws.Signal())
	default:
		return 1
	}
}
