package sessionshield

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// DockerSandbox manages fully-isolated Docker containers for processing
// external requests. Each request gets its own container with:
//   - Isolated filesystem, network, and PID namespace
//   - Resource limits (CPU, memory, pids)
//   - Time-to-live enforcement
//   - Clean lifecycle management (create → run → collect → remove)
//
// The main gateway process is NEVER affected by sandboxed containers.
type DockerSandbox struct {
	mu          sync.Mutex
	containers  map[string]*Container
	image       string
	network     string
	maxParallel int
	timeout     time.Duration
}

// DockerConfig configures the Docker sandbox.
type DockerConfig struct {
	Image        string
	Network      string
	MaxParallel  int
	Timeout      time.Duration
	MemoryLimit  string // e.g. "256m"
	CPUQuota     int    // e.g. 50000 = 0.5 CPU
}

// DefaultDockerConfig returns sensible defaults.
func DefaultDockerConfig() DockerConfig {
	return DockerConfig{
		Image:       "freebuff-gateway-sandbox:latest",
		Network:     "none", // No network access by default
		MaxParallel: 5,
		Timeout:     30 * time.Minute,
		MemoryLimit: "256m",
		CPUQuota:    50000, // 0.5 CPU
	}
}

// Container represents a running sandboxed Docker container.
type Container struct {
	ID        string        `json:"id"`
	Name      string        `json:"name"`
	State     string        `json:"state"`
	StartedAt time.Time     `json:"started_at"`
	Uptime    time.Duration `json:"uptime"`
	Image     string        `json:"image"`
	PID       int           `json:"pid,omitempty"`
	Error     string        `json:"error,omitempty"`
}

// ContainerStats holds resource usage statistics for a container.
type ContainerStats struct {
	CPUUsage    float64 `json:"cpu_usage"`
	MemoryUsage int64   `json:"memory_usage"`
	MemoryLimit int64   `json:"memory_limit"`
	NetRx       int64   `json:"net_rx"`
	NetTx       int64   `json:"net_tx"`
}

// SandboxStatus holds overall sandbox status.
type SandboxStatus struct {
	Running       int                   `json:"running"`
	MaxParallel   int                   `json:"max_parallel"`
	Image         string                `json:"image"`
	Network       string                `json:"network"`
	Containers    []Container           `json:"containers"`
	TotalSpawned  int                   `json:"total_spawned"`
	TotalStopped  int                   `json:"total_stopped"`
}

// NewDockerSandbox creates a new Docker sandbox manager.
func NewDockerSandbox(cfg DockerConfig) *DockerSandbox {
	return &DockerSandbox{
		containers:  make(map[string]*Container),
		image:       cfg.Image,
		network:     cfg.Network,
		maxParallel: cfg.MaxParallel,
		timeout:     cfg.Timeout,
	}
}

// IsAvailable checks if Docker is installed and the daemon is running.
func (d *DockerSandbox) IsAvailable() bool {
	cmd := exec.Command("docker", "info", "--format", "{{.ServerVersion}}")
	out, err := cmd.CombinedOutput()
	if err != nil {
		log.Printf("[docker-sandbox] docker not available: %v", err)
		return false
	}
	log.Printf("[docker-sandbox] docker available, version: %s", strings.TrimSpace(string(out)))
	return true
}

// BuildImage builds the sandbox worker Docker image if it doesn't exist.
func (d *DockerSandbox) BuildImage(ctx context.Context, contextDir string) error {
	// Check if image already exists
	check := exec.CommandContext(ctx, "docker", "image", "inspect", d.image)
	if err := check.Run(); err == nil {
		log.Printf("[docker-sandbox] image %s already exists, skipping build", d.image)
		return nil
	}

	log.Printf("[docker-sandbox] building image %s from %s", d.image, contextDir)
	cmd := exec.CommandContext(ctx, "docker", "build",
		"-f", contextDir+"/Dockerfile.sandbox",
		"-t", d.image,
		contextDir,
	)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("docker build: %w: %s", err, stderr.String())
	}
	log.Printf("[docker-sandbox] image %s built successfully", d.image)
	return nil
}

// Spawn creates a new Docker container for processing an isolated request.
// The container runs with resource limits and no network access.
func (d *DockerSandbox) Spawn(ctx context.Context, id string, envVars map[string]string) (*Container, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if len(d.containers) >= d.maxParallel {
		return nil, fmt.Errorf("docker-sandbox: max parallel containers reached (%d)", d.maxParallel)
	}
	if _, exists := d.containers[id]; exists {
		return nil, fmt.Errorf("docker-sandbox: container %s already exists", id)
	}

	containerName := "freebuff-sandbox-" + id

	// Build docker run command
	args := []string{
		"run", "-d",
		"--name", containerName,
		"--rm",                        // Auto-remove on stop
		"--network", d.network,        // No network by default
		"--memory", "256m",            // Memory limit
		"--cpus", "0.5",               // CPU limit
		"--pids-limit", "100",         // Process limit
		"--read-only",                 // Read-only rootfs
		"--tmpfs", "/tmp:size=64m",    // Writable tmp
		"--security-opt", "no-new-privileges",
		"--cap-drop", "ALL",           // Drop all capabilities
		"--label", "freebuff.sandbox=true",
		"--label", "freebuff.sandbox.id="+id,
	}

	// Add environment variables
	for k, v := range envVars {
		args = append(args, "-e", k+"="+v)
	}

	args = append(args, d.image)

	cmd := exec.CommandContext(ctx, "docker", args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("docker run: %w: %s", err, stderr.String())
	}

	containerID := strings.TrimSpace(string(out))
	log.Printf("[docker-sandbox] spawned container %s (id=%s)", id, containerID[:12])

	container := &Container{
		ID:        containerID,
		Name:      containerName,
		State:     "running",
		StartedAt: time.Now(),
		Image:     d.image,
	}
	d.containers[id] = container

	// Auto-expire after timeout
	go func() {
		timer := time.NewTimer(d.timeout)
		defer timer.Stop()
		select {
		case <-timer.C:
			log.Printf("[docker-sandbox] container %s expired after %v, stopping", id, d.timeout)
			d.Stop(id)
		case <-ctx.Done():
			d.Stop(id)
		}
	}()

	return container, nil
}

// Stop terminates and removes a specific container.
func (d *DockerSandbox) Stop(id string) error {
	d.mu.Lock()
	c, exists := d.containers[id]
	if !exists {
		d.mu.Unlock()
		return fmt.Errorf("docker-sandbox: container %s not found", id)
	}
	delete(d.containers, id)
	d.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Stop container (SIGTERM, then SIGKILL after 10s)
	cmd := exec.CommandContext(ctx, "docker", "stop", "-t", "10", c.Name)
	if err := cmd.Run(); err != nil {
		// Try force remove
		exec.CommandContext(ctx, "docker", "rm", "-f", c.Name).Run()
	}

	log.Printf("[docker-sandbox] stopped container %s", id)
	return nil
}

// StopAll terminates all running containers.
func (d *DockerSandbox) StopAll() {
	d.mu.Lock()
	ids := make([]string, 0, len(d.containers))
	for id := range d.containers {
		ids = append(ids, id)
	}
	d.mu.Unlock()

	for _, id := range ids {
		_ = d.Stop(id)
	}
	log.Printf("[docker-sandbox] stopped all containers")
}

// Exec executes a command inside a running container.
func (d *DockerSandbox) Exec(ctx context.Context, id string, cmd []string) ([]byte, error) {
	d.mu.Lock()
	c, exists := d.containers[id]
	d.mu.Unlock()

	if !exists {
		return nil, fmt.Errorf("docker-sandbox: container %s not found", id)
	}

	args := append([]string{"exec", c.Name}, cmd...)
	execCmd := exec.CommandContext(ctx, "docker", args...)
	return execCmd.CombinedOutput()
}

// Logs returns the logs of a container.
func (d *DockerSandbox) Logs(ctx context.Context, id string, tail int) (string, error) {
	d.mu.Lock()
	c, exists := d.containers[id]
	d.mu.Unlock()

	if !exists {
		return "", fmt.Errorf("docker-sandbox: container %s not found", id)
	}

	args := []string{"logs", "--tail", fmt.Sprintf("%d", tail), c.Name}
	cmd := exec.CommandContext(ctx, "docker", args...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// Stats returns resource usage for a running container.
func (d *DockerSandbox) Stats(ctx context.Context, id string) (*ContainerStats, error) {
	d.mu.Lock()
	c, exists := d.containers[id]
	d.mu.Unlock()

	if !exists {
		return nil, fmt.Errorf("docker-sandbox: container %s not found", id)
	}

	cmd := exec.CommandContext(ctx, "docker", "stats", c.Name, "--no-stream", "--format", "{{json .}}")
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("docker stats: %w", err)
	}

	// Parse docker stats JSON
	var raw struct {
		CPUPerc     string `json:"CPUPerc"`
		MemUsage    string `json:"MemUsage"`
		MemPerc     string `json:"MemPerc"`
		NetIO       string `json:"NetIO"`
		BlockIO     string `json:"BlockIO"`
		PIDs        string `json:"PIDs"`
	}
	if err := json.Unmarshal(out, &raw); err != nil {
		return nil, fmt.Errorf("parse stats: %w", err)
	}

	return &ContainerStats{
		CPUUsage:    parseCPUPercent(raw.CPUPerc),
		MemoryUsage: parseMemUsage(raw.MemUsage),
	}, nil
}

// ActiveContainers returns the count of running containers.
func (d *DockerSandbox) ActiveContainers() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.containers)
}

// ListContainers returns info about all running containers.
func (d *DockerSandbox) ListContainers() []Container {
	d.mu.Lock()
	defer d.mu.Unlock()

	out := make([]Container, 0, len(d.containers))
	for _, c := range d.containers {
		out = append(out, Container{
			ID:        c.ID,
			Name:      c.Name,
			State:     c.State,
			StartedAt: c.StartedAt,
			Uptime:    time.Since(c.StartedAt),
			Image:     c.Image,
		})
	}
	return out
}

// Status returns overall sandbox status.
func (d *DockerSandbox) Status() SandboxStatus {
	d.mu.Lock()
	defer d.mu.Unlock()

	return SandboxStatus{
		Running:     len(d.containers),
		MaxParallel: d.maxParallel,
		Image:       d.image,
		Network:     d.network,
		Containers:  d.ListContainers(),
	}
}

// Prune removes all stopped freebuff-sandbox containers.
func (d *DockerSandbox) Prune(ctx context.Context) (int, error) {
	cmd := exec.CommandContext(ctx, "docker", "rm",
		"-f", "$(docker ps -a -q --filter label=freebuff.sandbox=true)")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return 0, fmt.Errorf("docker prune: %w: %s", err, string(out))
	}
	return len(strings.Split(strings.TrimSpace(string(out)), "\n")), nil
}

// Handler returns an http.HandlerFunc for the sandbox status API.
func (d *DockerSandbox) Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(d.Status())
	}
}

func parseCPUPercent(s string) float64 {
	s = strings.TrimSuffix(s, "%")
	var v float64
	fmt.Sscanf(s, "%f", &v)
	return v
}

func parseMemUsage(s string) int64 {
	// Simplified: just parse the first number
	parts := strings.Fields(s)
	if len(parts) == 0 {
		return 0
	}
	var v int64
	fmt.Sscanf(parts[0], "%d", &v)
	return v
}
