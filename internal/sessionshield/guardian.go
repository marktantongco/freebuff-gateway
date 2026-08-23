package sessionshield

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"
)

// Guardian watches the main gateway process and restarts it if it crashes.
// It uses a PID file to track the child process and health probes to
// verify liveness.
type Guardian struct {
	binaryPath  string
	workDir     string
	lockPath    string
	healthURL   string
	maxRestarts int
	restartDelay time.Duration
	healthInterval time.Duration
}

// GuardianConfig holds configuration for the process guardian.
type GuardianConfig struct {
	BinaryPath     string
	WorkDir        string
	LockPath       string
	HealthURL      string
	MaxRestarts    int
	RestartDelay   time.Duration
	HealthInterval time.Duration
}

// DefaultGuardianConfig returns sensible defaults.
func DefaultGuardianConfig() GuardianConfig {
	return GuardianConfig{
		BinaryPath:     "./bin/freebuff-gateway",
		WorkDir:        ".",
		LockPath:       filepath.Join(os.TempDir(), "freebuff-gateway.lock"),
		HealthURL:      "http://localhost:30080/healthz",
		MaxRestarts:    50,
		RestartDelay:   2 * time.Second,
		HealthInterval: 10 * time.Second,
	}
}

// NewGuardian creates a new process guardian.
func NewGuardian(cfg GuardianConfig) *Guardian {
	return &Guardian{
		binaryPath:     cfg.BinaryPath,
		workDir:        cfg.WorkDir,
		lockPath:       cfg.LockPath,
		healthURL:      cfg.HealthURL,
		maxRestarts:    cfg.MaxRestarts,
		restartDelay:   cfg.RestartDelay,
		healthInterval: cfg.HealthInterval,
	}
}

// Run starts the guardian loop. It will:
// 1. Acquire the session lock (preventing another instance)
// 2. Start the gateway process
// 3. Monitor it with health probes
// 4. Restart on crash (up to MaxRestarts)
// 5. Release the lock on clean exit
func (g *Guardian) Run(ctx context.Context) error {
	lock := NewLock(g.lockPath)
	if err := lock.Acquire(); err != nil {
		return fmt.Errorf("guardian: %w", err)
	}
	defer lock.Release()

	log.Printf("[guardian] session lock acquired (PID %d)", os.Getpid())
	log.Printf("[guardian] protecting gateway process from session takeover")

	restartCount := 0
	for restartCount < g.maxRestarts {
		select {
		case <-ctx.Done():
			log.Printf("[guardian] context cancelled, shutting down")
			return nil
		default:
		}

		log.Printf("[guardian] starting gateway (attempt %d/%d)", restartCount+1, g.maxRestarts)
		err := g.runOnce(ctx)
		if err == nil {
			log.Printf("[guardian] gateway exited cleanly")
			return nil
		}

		restartCount++
		log.Printf("[guardian] gateway crashed: %v (restart %d/%d in %v)", err, restartCount, g.maxRestarts, g.restartDelay)

		select {
		case <-ctx.Done():
			return nil
		case <-time.After(g.restartDelay):
		}
	}

	return fmt.Errorf("guardian: exceeded max restarts (%d)", g.maxRestarts)
}

// runOnce starts the gateway and waits for it to exit or fail health checks.
func (g *Guardian) runOnce(ctx context.Context) error {
	cmd := exec.CommandContext(ctx, g.binaryPath)
	cmd.Dir = g.workDir
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setpgid: true, // Separate process group for clean kill
	}

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start: %w", err)
	}

	log.Printf("[guardian] gateway started (PID %d)", cmd.Process.Pid)

	// Health probe goroutine
	healthDone := make(chan struct{})
	go func() {
		defer close(healthDone)
		g.watchHealth(ctx, cmd.Process.Pid)
	}()

	// Wait for process to exit
	err := cmd.Wait()

	// Signal health watcher to stop
	select {
	case <-healthDone:
	default:
		// Health watcher is blocked; kill the process group
		syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		<-healthDone
	}

	return err
}

// watchHealth periodically checks if the process is alive.
func (g *Guardian) watchHealth(ctx context.Context, pid int) {
	ticker := time.NewTicker(g.healthInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Check if process is alive via signal(0)
			proc, err := os.FindProcess(pid)
			if err != nil {
				log.Printf("[guardian] health: process %d not found", pid)
				return
			}
			if err := proc.Signal(syscall.Signal(0)); err != nil {
				log.Printf("[guardian] health: process %d is dead", pid)
				return
			}
		}
	}
}

// Stop sends SIGTERM to a running gateway process identified by the lock file.
func StopGateway(lockPath string) error {
	pid, alive, err := StaleLockInfo(lockPath)
	if err != nil {
		return fmt.Errorf("stop: %w", err)
	}
	if !alive {
		return fmt.Errorf("stop: process %d not running", pid)
	}

	proc, err := os.FindProcess(pid)
	if err != nil {
		return fmt.Errorf("stop: find process: %w", err)
	}

	// Send SIGTERM first (graceful)
	if err := proc.Signal(syscall.SIGTERM); err != nil {
		return fmt.Errorf("stop: signal: %w", err)
	}

	// Wait up to 10s for clean shutdown
	for i := 0; i < 20; i++ {
		time.Sleep(500 * time.Millisecond)
		if err := proc.Signal(syscall.Signal(0)); err != nil {
			return nil // Process exited
		}
	}

	// Force kill
	_ = proc.Signal(syscall.SIGKILL)
	return nil
}

// Status returns the PID and health status of the guarded gateway.
func Status(lockPath, healthURL string) (pid int, alive bool, healthy bool) {
	p, a, err := StaleLockInfo(lockPath)
	if err != nil {
		return 0, false, false
	}
	return p, a, a // health check would require HTTP call
}
