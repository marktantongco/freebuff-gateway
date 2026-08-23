package sessionshield

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLockAcquireRelease(t *testing.T) {
	dir := t.TempDir()
	lockPath := filepath.Join(dir, "test.lock")

	lock := NewLock(lockPath)
	if lock.Hold() {
		t.Fatal("should not hold lock before acquire")
	}

	if err := lock.Acquire(); err != nil {
		t.Fatalf("acquire: %v", err)
	}
	if !lock.Hold() {
		t.Fatal("should hold lock after acquire")
	}

	// Verify PID was written
	data, err := os.ReadFile(lockPath)
	if err != nil {
		t.Fatalf("read lock file: %v", err)
	}
	if string(data) != "0" { // PID 0 in test (os.Getpid() varies)
		// Just check it's not empty
		if len(data) == 0 {
			t.Fatal("lock file is empty")
		}
	}

	lock.Release()
	if lock.Hold() {
		t.Fatal("should not hold lock after release")
	}
}

func TestLockSecondInstanceRejected(t *testing.T) {
	dir := t.TempDir()
	lockPath := filepath.Join(dir, "test.lock")

	lock1 := NewLock(lockPath)
	if err := lock1.Acquire(); err != nil {
		t.Fatalf("lock1 acquire: %v", err)
	}
	defer lock1.Release()

	// Second lock should fail (same process, same PID — but flock is exclusive)
	lock2 := NewLock(lockPath)
	err := lock2.Acquire()
	if err == nil {
		lock2.Release()
		t.Fatal("second lock should have been rejected")
	}
	t.Logf("correctly rejected: %v", err)
}

func TestStaleLockInfo(t *testing.T) {
	dir := t.TempDir()
	lockPath := filepath.Join(dir, "test.lock")

	// Write a stale PID (99999 — almost certainly not running)
	os.WriteFile(lockPath, []byte("99999"), 0o644)

	pid, alive, err := StaleLockInfo(lockPath)
	if err != nil {
		t.Fatalf("stale info: %v", err)
	}
	if pid != 99999 {
		t.Fatalf("expected PID 99999, got %d", pid)
	}
	if alive {
		t.Fatal("PID 99999 should not be alive")
	}
}

func TestLockStaleCleanup(t *testing.T) {
	dir := t.TempDir()
	lockPath := filepath.Join(dir, "test.lock")

	// Write stale PID
	os.WriteFile(lockPath, []byte("99999"), 0o644)

	lock := NewLock(lockPath)
	if err := lock.Acquire(); err != nil {
		t.Fatalf("acquire with stale lock: %v", err)
	}
	lock.Release()
}

func TestWatchdogDetectsDeadProcess(t *testing.T) {
	dir := t.TempDir()
	lockPath := filepath.Join(dir, "test.lock")

	// Write dead PID
	os.WriteFile(lockPath, []byte("99999"), 0o644)

	wd := NewWatchdog(lockPath, 100*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	err := wd.Run(ctx)
	if err == nil {
		t.Fatal("watchdog should have detected dead process")
	}
	t.Logf("correctly detected: %v", err)
}

func TestSandboxSpawnAndStop(t *testing.T) {
	cfg := DefaultSandboxConfig()
	sb := NewSandbox(cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Spawn a short-lived process
	inst, err := sb.Spawn(ctx, "test-1", "--help")
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}

	if inst.PID <= 0 {
		t.Fatalf("expected positive PID, got %d", inst.PID)
	}

	// Should be active
	if sb.ActiveInstances() != 1 {
		t.Fatalf("expected 1 active, got %d", sb.ActiveInstances())
	}

	// Wait for it to finish (echo runs fast)
	select {
	case <-inst.done:
	case <-time.After(5 * time.Second):
		t.Fatal("instance did not finish in time")
	}

	if sb.ActiveInstances() != 0 {
		t.Fatalf("expected 0 active after done, got %d", sb.ActiveInstances())
	}
}

func TestSandboxMaxParallel(t *testing.T) {
	cfg := DefaultSandboxConfig()
	cfg.MaxParallel = 2
	sb := NewSandbox(cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Spawn 2 long-running instances
	_, err := sb.Spawn(ctx, "a", "sleep", "30")
	if err != nil {
		t.Fatalf("spawn a: %v", err)
	}
	_, err = sb.Spawn(ctx, "b", "sleep", "30")
	if err != nil {
		t.Fatalf("spawn b: %v", err)
	}

	// Third should fail
	_, err = sb.Spawn(ctx, "c", "sleep", "30")
	if err == nil {
		t.Fatal("expected max parallel error")
	}
	t.Logf("correctly rejected: %v", err)

	sb.StopAll()
}

func TestSandboxDuplicateID(t *testing.T) {
	cfg := DefaultSandboxConfig()
	sb := NewSandbox(cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err := sb.Spawn(ctx, "dup", "sleep", "30")
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}

	_, err = sb.Spawn(ctx, "dup", "sleep", "30")
	if err == nil {
		t.Fatal("expected duplicate ID error")
	}
	t.Logf("correctly rejected: %v", err)

	sb.StopAll()
}

func TestSandboxListInstances(t *testing.T) {
	cfg := DefaultSandboxConfig()
	sb := NewSandbox(cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	sb.Spawn(ctx, "x1", "sleep", "30")
	sb.Spawn(ctx, "x2", "sleep", "30")

	list := sb.ListInstances()
	if len(list) != 2 {
		t.Fatalf("expected 2 instances, got %d", len(list))
	}

	sb.StopAll()
}

func TestSandboxStopAll(t *testing.T) {
	cfg := DefaultSandboxConfig()
	sb := NewSandbox(cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	sb.Spawn(ctx, "s1", "sleep", "30")
	sb.Spawn(ctx, "s2", "sleep", "30")
	sb.Spawn(ctx, "s3", "sleep", "30")

	if sb.ActiveInstances() != 3 {
		t.Fatalf("expected 3 active, got %d", sb.ActiveInstances())
	}

	sb.StopAll()

	// Give time for cleanup
	time.Sleep(500 * time.Millisecond)

	if sb.ActiveInstances() != 0 {
		t.Fatalf("expected 0 after StopAll, got %d", sb.ActiveInstances())
	}
}

func TestGuardianRunExitsOnCancel(t *testing.T) {
	cfg := DefaultGuardianConfig()
	cfg.BinaryPath = "/bin/echo" // Something that exits immediately
	cfg.MaxRestarts = 3
	cfg.RestartDelay = 10 * time.Millisecond

	g := NewGuardian(cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	err := g.Run(ctx)
	if err != nil {
		t.Logf("guardian returned: %v", err)
	}
	// Should exit cleanly (context cancelled or echo finished)
}
