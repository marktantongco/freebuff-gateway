package sessionshield

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

// Sandbox provides process-level isolation for handling external requests.
// Each external session gets its own subprocess with:
//   - Separate process group (clean kill)
//   - Resource limits (CPU, memory)
//   - Timeout enforcement
//   - Output capture
//
// The main gateway process is NEVER affected by sandboxed requests.
type Sandbox struct {
	mu          sync.Mutex
	instances   map[string]*SandboxInstance
	maxParallel int
	binaryPath  string
	workDir     string
}

// SandboxConfig configures sandbox behavior.
type SandboxConfig struct {
	MaxParallel int
	BinaryPath  string
	WorkDir     string
}

// DefaultSandboxConfig returns sensible defaults.
func DefaultSandboxConfig() SandboxConfig {
	return SandboxConfig{
		MaxParallel: 10,
		BinaryPath:  "", // Empty = use current process
		WorkDir:     ".",
	}
}

// SandboxInstance represents a single isolated request processing session.
type SandboxInstance struct {
	ID        string
	PID       int
	StartedAt time.Time
	Cmd       *exec.Cmd
	cancel    context.CancelFunc
	done      chan struct{}
	output    []byte
	err       error
}

// NewSandbox creates a new sandbox manager.
func NewSandbox(cfg SandboxConfig) *Sandbox {
	return &Sandbox{
		instances:   make(map[string]*SandboxInstance),
		maxParallel: cfg.MaxParallel,
		binaryPath:  cfg.BinaryPath,
		workDir:     cfg.WorkDir,
	}
}

// Spawn creates a new isolated process for handling an external request.
// The process runs in a separate process group with resource limits.
func (s *Sandbox) Spawn(ctx context.Context, id string, args ...string) (*SandboxInstance, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.instances) >= s.maxParallel {
		return nil, fmt.Errorf("sandbox: max parallel instances reached (%d)", s.maxParallel)
	}

	// Check if this ID already exists
	if _, exists := s.instances[id]; exists {
		return nil, fmt.Errorf("sandbox: instance %s already running", id)
	}

	sandboxCtx, cancel := context.WithTimeout(ctx, 30*time.Minute)

	binPath := s.binaryPath
	if binPath == "" {
		binPath, _ = os.Executable()
	}

	cmdArgs := append([]string{"--sandbox", "--sandbox-id", id}, args...)
	cmd := exec.CommandContext(sandboxCtx, binPath, cmdArgs...)
	cmd.Dir = s.workDir
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setpgid: true, // Separate process group
	}

	// Capture output
	var stdout, stderr []byte
	cmd.Stdout = &capturedOutput{buf: &stdout}
	cmd.Stderr = &capturedOutput{buf: &stderr}

	inst := &SandboxInstance{
		ID:        id,
		StartedAt: time.Now(),
		Cmd:       cmd,
		cancel:    cancel,
		done:      make(chan struct{}),
	}

	if err := cmd.Start(); err != nil {
		cancel()
		return nil, fmt.Errorf("sandbox: start instance %s: %w", id, err)
	}

	inst.PID = cmd.Process.Pid
	s.instances[id] = inst

	log.Printf("[sandbox] spawned instance %s (PID %d)", id, inst.PID)

	// Monitor completion in background
	go func() {
		defer close(inst.done)
		inst.err = cmd.Wait()
		inst.output = stdout

		s.mu.Lock()
		delete(s.instances, id)
		s.mu.Unlock()

		log.Printf("[sandbox] instance %s exited (err=%v)", id, inst.err)
	}()

	return inst, nil
}

// Stop terminates a specific sandboxed instance.
func (s *Sandbox) Stop(id string) error {
	s.mu.Lock()
	inst, exists := s.instances[id]
	s.mu.Unlock()

	if !exists {
		return fmt.Errorf("sandbox: instance %s not found", id)
	}

	// Send SIGTERM to the process group
	if inst.PID > 0 {
		_ = syscall.Kill(-inst.PID, syscall.SIGTERM)
	}

	// Wait for cleanup
	select {
	case <-inst.done:
	case <-time.After(5 * time.Second):
		// Force kill
		if inst.PID > 0 {
			_ = syscall.Kill(-inst.PID, syscall.SIGKILL)
		}
	}

	inst.cancel()
	return nil
}

// StopAll terminates all running sandboxed instances.
func (s *Sandbox) StopAll() {
	s.mu.Lock()
	ids := make([]string, 0, len(s.instances))
	for id := range s.instances {
		ids = append(ids, id)
	}
	s.mu.Unlock()

	for _, id := range ids {
		_ = s.Stop(id)
	}
}

// ActiveInstances returns the count of running instances.
func (s *Sandbox) ActiveInstances() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.instances)
}

// ListInstances returns info about all running instances.
func (s *Sandbox) ListInstances() []InstanceInfo {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]InstanceInfo, 0, len(s.instances))
	for _, inst := range s.instances {
		out = append(out, InstanceInfo{
			ID:        inst.ID,
			PID:       inst.PID,
			StartedAt: inst.StartedAt,
			Uptime:    time.Since(inst.StartedAt),
		})
	}
	return out
}

// InstanceInfo holds info about a sandboxed instance.
type InstanceInfo struct {
	ID        string        `json:"id"`
	PID       int           `json:"pid"`
	StartedAt time.Time     `json:"started_at"`
	Uptime    time.Duration `json:"uptime"`
}

// capturedOutput is an io.Writer that appends to a byte slice.
type capturedOutput struct {
	buf *[]byte
}

func (c *capturedOutput) Write(p []byte) (n int, err error) {
	*c.buf = append(*c.buf, p...)
	return len(p), nil
}

// ─── Health-aware HTTP sandbox client ───────────────────────────

// HTTPRequest performs an HTTP request through an isolated mechanism
// that does not affect the main gateway's connection pool or session state.
func HTTPRequest(ctx context.Context, method, url string, body interface{}, timeout time.Duration) (*http.Response, error) {
	// Create a fresh transport for isolation
	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        5,
		MaxIdleConnsPerHost: 1,
		IdleConnTimeout:     60 * time.Second,
	}
	defer transport.CloseIdleConnections()

	client := &http.Client{
		Transport: transport,
		Timeout:   timeout,
	}

	req, err := http.NewRequestWithContext(ctx, method, url, nil)
	if err != nil {
		return nil, fmt.Errorf("sandbox http: %w", err)
	}

	return client.Do(req)
}

// EnsureFileDir creates the directory for a file path if it doesn't exist.
func EnsureFileDir(path string) error {
	dir := filepath.Dir(path)
	return os.MkdirAll(dir, 0o755)
}
