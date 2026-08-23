package sessionshield

import (
	"context"
	"testing"
	"time"
)

func TestDockerSandboxIsAvailable(t *testing.T) {
	cfg := DefaultDockerConfig()
	sb := NewDockerSandbox(cfg)

	// This test passes whether Docker is available or not — it just reports
	if sb.IsAvailable() {
		t.Log("Docker is available — full integration tests will run")
	} else {
		t.Log("Docker not available — skipping container tests")
	}
}

func TestDockerSandboxSpawnMaxParallel(t *testing.T) {
	cfg := DefaultDockerConfig()
	cfg.MaxParallel = 2
	sb := NewDockerSandbox(cfg)

	if !sb.IsAvailable() {
		t.Skip("Docker not available")
	}

	// Build image first
	ctx := context.Background()
	if err := sb.BuildImage(ctx, "."); err != nil {
		t.Skipf("Cannot build sandbox image: %v", err)
	}

	// Spawn containers
	_, err := sb.Spawn(ctx, "test-1", nil)
	if err != nil {
		t.Fatalf("spawn 1: %v", err)
	}

	_, err = sb.Spawn(ctx, "test-2", nil)
	if err != nil {
		t.Fatalf("spawn 2: %v", err)
	}

	// Third should fail
	_, err = sb.Spawn(ctx, "test-3", nil)
	if err == nil {
		t.Fatal("expected max parallel error")
	}
	t.Logf("correctly rejected: %v", err)

	sb.StopAll()
}

func TestDockerSandboxSpawnDuplicateID(t *testing.T) {
	cfg := DefaultDockerConfig()
	sb := NewDockerSandbox(cfg)

	if !sb.IsAvailable() {
		t.Skip("Docker not available")
	}

	ctx := context.Background()
	if err := sb.BuildImage(ctx, "."); err != nil {
		t.Skipf("Cannot build sandbox image: %v", err)
	}

	_, err := sb.Spawn(ctx, "dup-test", nil)
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}

	_, err = sb.Spawn(ctx, "dup-test", nil)
	if err == nil {
		t.Fatal("expected duplicate ID error")
	}
	t.Logf("correctly rejected: %v", err)

	sb.StopAll()
}

func TestDockerSandboxStopAndStatus(t *testing.T) {
	cfg := DefaultDockerConfig()
	sb := NewDockerSandbox(cfg)

	if !sb.IsAvailable() {
		t.Skip("Docker not available")
	}

	ctx := context.Background()
	if err := sb.BuildImage(ctx, "."); err != nil {
		t.Skipf("Cannot build sandbox image: %v", err)
	}

	_, err := sb.Spawn(ctx, "stop-test", nil)
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}

	status := sb.Status()
	if status.Running != 1 {
		t.Fatalf("expected 1 running, got %d", status.Running)
	}
	if status.MaxParallel != cfg.MaxParallel {
		t.Fatalf("expected max parallel %d, got %d", cfg.MaxParallel, status.MaxParallel)
	}

	if err := sb.Stop("stop-test"); err != nil {
		t.Fatalf("stop: %v", err)
	}

	// Wait for removal
	time.Sleep(500 * time.Millisecond)

	status = sb.Status()
	if status.Running != 0 {
		t.Fatalf("expected 0 running after stop, got %d", status.Running)
	}
}

func TestDockerSandboxListContainers(t *testing.T) {
	cfg := DefaultDockerConfig()
	sb := NewDockerSandbox(cfg)

	if !sb.IsAvailable() {
		t.Skip("Docker not available")
	}

	ctx := context.Background()
	if err := sb.BuildImage(ctx, "."); err != nil {
		t.Skipf("Cannot build sandbox image: %v", err)
	}

	sb.Spawn(ctx, "list-1", nil)
	sb.Spawn(ctx, "list-2", nil)

	list := sb.ListContainers()
	if len(list) != 2 {
		t.Fatalf("expected 2 containers, got %d", len(list))
	}

	for _, c := range list {
		if c.State != "running" {
			t.Fatalf("expected running state, got %s", c.State)
		}
		if c.Image != cfg.Image {
			t.Fatalf("expected image %s, got %s", cfg.Image, c.Image)
		}
	}

	sb.StopAll()
}

func TestDockerSandboxStopNotFound(t *testing.T) {
	cfg := DefaultDockerConfig()
	sb := NewDockerSandbox(cfg)

	err := sb.Stop("nonexistent")
	if err == nil {
		t.Fatal("expected error for nonexistent container")
	}
	t.Logf("correct error: %v", err)
}

func TestDockerSandboxStopAllEmpty(t *testing.T) {
	cfg := DefaultDockerConfig()
	sb := NewDockerSandbox(cfg)

	// Should not panic
	sb.StopAll()

	if sb.ActiveContainers() != 0 {
		t.Fatalf("expected 0 active, got %d", sb.ActiveContainers())
	}
}

func TestDockerSandboxEnvVars(t *testing.T) {
	cfg := DefaultDockerConfig()
	sb := NewDockerSandbox(cfg)

	if !sb.IsAvailable() {
		t.Skip("Docker not available")
	}

	ctx := context.Background()
	if err := sb.BuildImage(ctx, "."); err != nil {
		t.Skipf("Cannot build sandbox image: %v", err)
	}

	envVars := map[string]string{
		"TEST_VAR":   "hello",
		"ANOTHER_VAR": "world",
	}

	_, err := sb.Spawn(ctx, "env-test", envVars)
	if err != nil {
		t.Fatalf("spawn with env: %v", err)
	}

	// Verify env vars are set
	out, err := sb.Exec(ctx, "env-test", []string{"env"})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}

	output := string(out)
	if !contains(output, "TEST_VAR=hello") {
		t.Fatal("TEST_VAR not set correctly")
	}
	if !contains(output, "ANOTHER_VAR=world") {
		t.Fatal("ANOTHER_VAR not set correctly")
	}

	sb.StopAll()
}

func TestDockerSandboxLogs(t *testing.T) {
	cfg := DefaultDockerConfig()
	sb := NewDockerSandbox(cfg)

	if !sb.IsAvailable() {
		t.Skip("Docker not available")
	}

	ctx := context.Background()
	if err := sb.BuildImage(ctx, "."); err != nil {
		t.Skipf("Cannot build sandbox image: %v", err)
	}

	_, err := sb.Spawn(ctx, "logs-test", nil)
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}

	// Wait a moment for container to start
	time.Sleep(1 * time.Second)

	logs, err := sb.Logs(ctx, "logs-test", 10)
	if err != nil {
		t.Fatalf("logs: %v", err)
	}
	t.Logf("Container logs: %s", logs)

	sb.StopAll()
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(s) > 0 && containsSubstr(s, substr))
}

func containsSubstr(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}
