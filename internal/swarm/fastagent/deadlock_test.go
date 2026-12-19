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

package fastagent

import (
	"fmt"
	"strings"
	"testing"
)

func buildRealistic50KBTimeoutDump() string {
	var sb strings.Builder
	sb.WriteString("=== RUN   TestSetupOK\n--- PASS: TestSetupOK (0.01s)\n")
	sb.WriteString("=== RUN   TestDeadlockABBA\n")
	sb.WriteString("panic: test timed out after 15s\n")
	sb.WriteString("\trunning tests:\n")
	sb.WriteString("\t\tTestDeadlockABBA (15s)\n\n")

	// Alarm dumper goroutine (noise).
	sb.WriteString(`goroutine 999 [running]:
testing.(*M).startAlarm.func1()
	/usr/local/go/src/testing/testing.go:2366 +0x385
created by time.goFunc
	/usr/local/go/src/time/sleep.go:177 +0x2d

goroutine 1 [chan receive, 1 minutes]:
testing.(*T).Run(0xc000102d00, {0x534a10?, 0x10?}, 0x558320)
	/usr/local/go/src/testing/testing.go:1751 +0x3f0
testing.runTests.func1(0xc000102b60)
	/usr/local/go/src/testing/testing.go:2161 +0x37
testing.tRunner(0xc000102b60, 0xc0000d9c70)
	/usr/local/go/src/testing/testing.go:1690 +0xf4
testing.runTests(0xc0000120a8, {0x6c4c00, 0x2, 0x2}, {0x0?, 0x0?, 0x0?})
	/usr/local/go/src/testing/testing.go:2159 +0x445
testing.(*M).Run(0xc0000b40a0)
	/usr/local/go/src/testing/testing.go:2027 +0x68b
main.main()
	_testmain.go:55 +0x16c

goroutine 2 [force gc (idle)]:
runtime.gopark(0x0?, 0x0?, 0x0?, 0x0?, 0x0?)
	/usr/local/go/src/runtime/proc.go:402 +0xce
runtime.forcegchelper()
	/usr/local/go/src/runtime/proc.go:326 +0xb3
runtime.goexit({})
	/usr/local/go/src/runtime/asm_amd64.s:1695 +0x1

goroutine 3 [GC sweep wait]:
runtime.gopark(0x1?, 0x0?, 0x0?, 0x0?, 0x0?)
	/usr/local/go/src/runtime/proc.go:402 +0xce
runtime.bgsweep(0xc00007c000)
	/usr/local/go/src/runtime/mgcsweep.go:318 +0xdf

goroutine 4 [finalizer wait]:
runtime.gopark(0xc000060648?, 0x40e7c5?, 0xa8?, 0x1?, 0x0?)
	/usr/local/go/src/runtime/proc.go:402 +0xce
runtime.runfinq()
	/usr/local/go/src/runtime/mfinal.go:194 +0x107

goroutine 5 [syscall]:
os/signal.signal_recv()
	/usr/local/go/src/runtime/sigqueue.go:152 +0x29
os/signal.loop()
	/usr/local/go/src/os/signal/signal_unix.go:23 +0x13

`)

	// AB/BA mutex cycle goroutines (high priority!).
	sb.WriteString(`goroutine 34 [sync.Mutex.Lock, 1 minutes]:
internal/sync.(*Mutex).lockSlow(0xc00012a000)
	/usr/local/go/src/internal/sync/mutex.go:173 +0x15d
sync.(*Mutex).Lock(...)
	/usr/local/go/src/sync/mutex.go:92
example.com/bank.(*Account).Transfer(0xc00012a000, 0xc00012a040, 0x64)
	/workspace/account.go:45 +0x65
example.com/bank.TestDeadlockABBA.func1()
	/workspace/account_test.go:24 +0x31
created by example.com/bank.TestDeadlockABBA in goroutine 18
	/workspace/account_test.go:22 +0x9a

goroutine 35 [sync.Mutex.Lock, 1 minutes]:
internal/sync.(*Mutex).lockSlow(0xc00012a040)
	/usr/local/go/src/internal/sync/mutex.go:173 +0x15d
sync.(*Mutex).Lock(...)
	/usr/local/go/src/sync/mutex.go:92
example.com/bank.(*Account).Audit(0xc00012a040, 0xc00012a000)
	/workspace/account.go:62 +0x78
example.com/bank.TestDeadlockABBA.func2()
	/workspace/account_test.go:31 +0x31
created by example.com/bank.TestDeadlockABBA in goroutine 18
	/workspace/account_test.go:29 +0xaa

`)

	// 4 identical reader goroutines blocked on RWMutex.RLock with different pointers.
	for i := 0; i < 4; i++ {
		fmt.Fprintf(&sb, `goroutine %d [sync.RWMutex.RLock, 1 minutes]:
sync.runtime_SemacquireRWMutexR(0xc00012a%03x?, 0x0?, 0x0?)
	/usr/local/go/src/runtime/sema.go:100 +0x25
sync.(*RWMutex).RLock(...)
	/usr/local/go/src/sync/rwmutex.go:72
example.com/bank.(*Ledger).Snapshot(0xc00012a%03x)
	/workspace/ledger.go:118 +0x44
example.com/bank.TestDeadlockABBA.func3()
	/workspace/account_test.go:38 +0x25
created by example.com/bank.TestDeadlockABBA in goroutine 18
	/workspace/account_test.go:36 +0xc0

`, 40+i, i*0x10, i*0x10)
	}

	// Pad with realistic noise goroutines (> 50 KB total): IO wait, sleep, GC workers, subtest runners.
	gid := 100
	for sb.Len() < 52*1024 {
		fmt.Fprintf(&sb, `goroutine %d [IO wait]:
internal/poll.runtime_pollWait(0x7f1a000%04x, 0x72)
	/usr/local/go/src/runtime/netpoll.go:345 +0x85
internal/poll.(*pollDesc).wait(0xc00020%04x, 0x72?, 0x0)
	/usr/local/go/src/internal/poll/fd_poll_runtime.go:84 +0x27
internal/poll.(*FD).Read(0xc00020%04x, {0xc000300000, 0x1000, 0x1000})
	/usr/local/go/src/internal/poll/fd_unix.go:164 +0x27a
net.(*netFD).Read(0xc00020%04x, {0xc000300000?, 0x0?, 0x0?})
	/usr/local/go/src/net/fd_posix.go:55 +0x25

goroutine %d [sleep]:
time.Sleep(0x3b9aca00)
	/usr/local/go/src/runtime/time.go:195 +0x115
example.com/bank.(*Metrics).loop(0xc00040%04x)
	/workspace/metrics.go:29 +0x40
created by example.com/bank.NewMetrics in goroutine 18
	/workspace/metrics.go:18 +0x70

goroutine %d [GC worker (idle)]:
runtime.gopark(0x123456%04x?, 0x0?, 0x0?, 0x0?, 0x0?)
	/usr/local/go/src/runtime/proc.go:402 +0xce
runtime.gcBgMarkWorker()
	/usr/local/go/src/runtime/mgc.go:1310 +0xe5

goroutine %d [chan receive]:
testing.(*T).Run(0xc00050%04x, {0x534a10?, 0x8?}, 0x558320)
	/usr/local/go/src/testing/testing.go:1751 +0x3f0
example.com/bank.TestSubtestParent(0xc00050%04x)
	/workspace/account_test.go:90 +0x55
testing.tRunner(0xc00050%04x, 0x558310)
	/usr/local/go/src/testing/testing.go:1690 +0xf4

`, gid, gid, gid, gid, gid, gid+1, gid, gid+2, gid, gid+3, gid, gid, gid)
		gid += 4
	}
	sb.WriteString("FAIL\texample.com/bank\t15.012s\nFAIL\n")
	return sb.String()
}

func TestDistillGoroutineDump_50KB_ABBAAndDedup(t *testing.T) {
	raw := buildRealistic50KBTimeoutDump()
	if len(raw) < 50*1024 {
		t.Fatalf("fixture too small: %d bytes", len(raw))
	}

	got := DistillGoroutineDump(raw)
	ratio := float64(len(raw)) / float64(len(got))
	t.Logf("DistillGoroutineDump compression: %d bytes -> %d bytes (%.1fx compression, %.1f%% reduction)",
		len(raw), len(got), ratio, (1.0-float64(len(got))/float64(len(raw)))*100)

	if !strings.HasPrefix(got, deadlockSummaryHeader+"\n") {
		t.Fatalf("expected output to start with %q, got:\n%s", deadlockSummaryHeader, got)
	}
	if len(got) >= 3072 {
		t.Fatalf("distilled output too large: %d bytes (want < 3072)\n%s", len(got), got)
	}

	for _, want := range []string{
		"Trigger: panic: test timed out after 15s",
		"Running tests: TestDeadlockABBA (15s)",
		"sync.Mutex.Lock",
		"account.go:45",
		"account.go:62",
		"sync.RWMutex.RLock",
		"[x4 identical goroutines]",
		"ledger.go:118",
		"FAIL\texample.com/bank",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("distilled output missing %q:\n%s", want, got)
		}
	}

	for _, noise := range []string{
		"runtime.gcBgMarkWorker",
		"internal/poll",
		"signal_recv",
		"time.Sleep",
		"testing.(*T).Run",
		"testing.(*M).startAlarm",
		"metrics.go:29",
	} {
		if strings.Contains(got, noise) {
			t.Errorf("distilled output should filter noise %q:\n%s", noise, got)
		}
	}

	// Verify idempotency.
	if second := DistillGoroutineDump(got); second != got {
		t.Fatalf("DistillGoroutineDump is not idempotent:\nfirst:\n%s\nsecond:\n%s", got, second)
	}
}

func TestDistillGoroutineDump_NetPipeWriteBlockAndDeadlockHeader(t *testing.T) {
	dump := `=== RUN   TestPipeDeadlock
fatal error: all goroutines are asleep - deadlock!

goroutine 1 [chan receive]:
testing.(*T).Run(0xc000102d00, {0x534a10?, 0x10?}, 0x558320)
	/usr/local/go/src/testing/testing.go:1751 +0x3f0
testing.tRunner(0xc000102b60, 0xc0000d9c70)
	/usr/local/go/src/testing/testing.go:1690 +0xf4

goroutine 51 [select, 1 minutes]:
net.(*pipe).write(0xc000200000, {0xc000210000, 0x100, 0x100})
	/usr/local/go/src/net/pipe.go:195 +0x1b4
net.(*pipe).Write(0xc000200000, {0xc000210000?, 0x100?, 0x100?})
	/usr/local/go/src/net/pipe.go:177 +0x38
example.com/proxy.(*Relay).Forward(0xc000180000, {0x612340, 0xc000200000})
	/workspace/relay.go:71 +0x8c
created by example.com/proxy.TestPipeDeadlock in goroutine 18
	/workspace/relay_test.go:19 +0x55

goroutine 52 [chan send]:
example.com/proxy.(*Relay).Drain(0xc000180000)
	/workspace/relay.go:104 +0x42
created by example.com/proxy.TestPipeDeadlock in goroutine 18
	/workspace/relay_test.go:22 +0x66
`
	got := DistillGoroutineDump(dump)
	if !strings.HasPrefix(got, deadlockSummaryHeader+"\n") {
		t.Fatalf("expected distilled summary, got:\n%s", got)
	}
	for _, want := range []string{
		"fatal error: all goroutines are asleep - deadlock!",
		"net.(*pipe).Write(...)",
		"net/pipe.go:177",
		"relay.go:71",
		"relay.go:104",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
	// net.(*pipe).Write should outrank plain chan send.
	if strings.Index(got, "relay.go:71") > strings.Index(got, "relay.go:104") {
		t.Errorf("expected net.(*pipe).Write goroutine to be prioritized before plain chan send:\n%s", got)
	}
}

func TestDistillGoroutineDump_KeepsLockHeldInTestCleanupAndCapsTop6(t *testing.T) {
	var sb strings.Builder
	sb.WriteString("panic: test timed out after 10s\n\n")
	// testing.tRunner blocked on a mutex in cleanup MUST be kept.
	sb.WriteString(`goroutine 12 [sync.Mutex.Lock, 1 minutes]:
sync.(*Mutex).Lock(0xc000010000)
	/usr/local/go/src/sync/mutex.go:92
example.com/svc.(*Server).Close(0xc000010000)
	/workspace/server.go:95 +0x30
testing.(*common).Cleanup.func1()
	/usr/local/go/src/testing/testing.go:1182 +0x25
testing.tRunner(0xc000102e00, 0x558320)
	/usr/local/go/src/testing/testing.go:1690 +0xf4

`)
	// Add 10 distinct channel-blocked goroutines to verify top-6 cap.
	for i := 0; i < 10; i++ {
		fmt.Fprintf(&sb, `goroutine %d [chan receive]:
example.com/svc.workerFunc%d(0xc000%04x)
	/workspace/worker_%d.go:%d +0x20

`, 20+i, i, i, i, 10+i)
	}

	got := DistillGoroutineDump(sb.String())
	if !strings.Contains(got, "server.go:95") {
		t.Fatalf("expected cleanup mutex deadlock goroutine to be kept:\n%s", got)
	}
	if !strings.Contains(got, "showing top 6") {
		t.Fatalf("expected top-6 cap in header:\n%s", got)
	}
	if strings.Contains(got, "#7 goroutine") {
		t.Fatalf("should not emit more than 6 distinct goroutines:\n%s", got)
	}
}

func TestDistillGoroutineDump_PassthroughNonTimeout(t *testing.T) {
	cases := []string{
		"",
		"=== RUN   TestAdd\n    add_test.go:10: got 3 want 5\n--- FAIL: TestAdd (0.00s)\nFAIL\n",
		"panic: runtime error: index out of range [3] with length 3\n\ngoroutine 18 [running]:\nexample.com/foo.Bar()\n\t/workspace/foo.go:12 +0x10\n",
		"WARNING: DATA RACE\nWrite at 0x00c0000120a0 by goroutine 7:\n  example.com/foo.Inc()\n",
	}
	for i, tc := range cases {
		if got := DistillGoroutineDump(tc); got != tc {
			t.Errorf("case %d: non-timeout output was modified:\ngot:  %q\nwant: %q", i, got, tc)
		}
	}
}

func TestCompactGoTestOutput_DistillsDeadlockEvenWithZeroPassedTests(t *testing.T) {
	// Zero passing tests: old compactGoTestOutput returned raw dump untouched.
	raw := strings.Replace(buildRealistic50KBTimeoutDump(), "=== RUN   TestSetupOK\n--- PASS: TestSetupOK (0.01s)\n", "", 1)
	got := compactGoTestOutput(raw)
	if !strings.HasPrefix(got, deadlockSummaryHeader+"\n") {
		t.Fatalf("expected compactGoTestOutput to distill deadlock even with 0 passing tests, got len=%d", len(got))
	}
	if len(got) >= 3072 {
		t.Fatalf("expected compacted deadlock output < 3 KB, got %d bytes", len(got))
	}
}
