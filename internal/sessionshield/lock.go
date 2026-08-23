package sessionshield

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Lock provides an exclusive PID-file lock that prevents multiple gateway
// instances from running simultaneously and protects the session from
// being taken over by outside activity.
//
// Uses raw syscall.Open + flock(2) to avoid Go runtime interference
// with the file descriptor (os.File.Fd() puts fds into non-blocking
// mode which can break flock).
type Lock struct {
	path       string
	rawFD      int // raw file descriptor — not managed by Go runtime
	obtained   bool
	pidWritten bool
}

// NewLock creates a lock at the given path.
func NewLock(path string) *Lock {
	return &Lock{path: path, rawFD: -1}
}

// Acquire attempts to obtain an exclusive lock. It will:
//  1. Check for a stale PID file and clean it up
//  2. Open the lock file with raw syscall
//  3. Attempt flock(LOCK_EX|LOCK_NB)
//  4. Write our PID
func (l *Lock) Acquire() error {
	dir := filepath.Dir(l.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("lock: mkdir %s: %w", dir, err)
	}

	// Check for stale lock
	if existingPID, err := l.readPID(); err == nil {
		if isAlive(existingPID) {
			return fmt.Errorf("lock: gateway already running (PID %d)", existingPID)
		}
		// Stale lock — remove
		os.Remove(l.path)
	}

	// Open with raw syscall to avoid Go runtime fd management
	fd, err := syscall.Open(l.path, syscall.O_CREAT|syscall.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("lock: open %s: %w", l.path, err)
	}

	// Non-blocking exclusive flock
	if err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		syscall.Close(fd)
		return fmt.Errorf("lock: cannot acquire exclusive lock on %s (another instance running?): %w", l.path, err)
	}

	// Write our PID (overwrite any stale content)
	pidStr := strconv.Itoa(os.Getpid())
	if err := syscall.Ftruncate(fd, 0); err != nil {
		syscall.Flock(fd, syscall.LOCK_UN)
		syscall.Close(fd)
		return fmt.Errorf("lock: truncate: %w", err)
	}
	pidBytes := []byte(pidStr)
	if _, err := syscall.Write(fd, pidBytes); err != nil {
		syscall.Flock(fd, syscall.LOCK_UN)
		syscall.Close(fd)
		return fmt.Errorf("lock: write pid: %w", err)
	}

	l.rawFD = fd
	l.obtained = true
	l.pidWritten = true
	return nil
}

// Release frees the lock and closes the fd.
func (l *Lock) Release() {
	if l.rawFD < 0 {
		return
	}
	syscall.Flock(l.rawFD, syscall.LOCK_UN)
	syscall.Close(l.rawFD)
	l.rawFD = -1
	os.Remove(l.path)
	l.obtained = false
}

// Hold returns true if this process currently holds the lock.
func (l *Lock) Hold() bool {
	return l.obtained
}

// StaleLockInfo returns info about any existing lock file.
func StaleLockInfo(path string) (pid int, alive bool, err error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, false, err
	}
	pid, err = strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		return 0, false, fmt.Errorf("lock: corrupt pid file: %w", err)
	}
	return pid, isAlive(pid), nil
}

func (l *Lock) readPID() (int, error) {
	data, err := os.ReadFile(l.path)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(strings.TrimSpace(string(data)))
}

func isAlive(pid int) bool {
	proc, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	err = proc.Signal(syscall.Signal(0))
	return err == nil
}

// Watchdog periodically checks if the lock is still held and the process
// is alive. Returns a channel that receives an error if the lock is lost.
type Watchdog struct {
	interval time.Duration
	lockPath string
}

// NewWatchdog creates a watchdog that polls the lock file.
func NewWatchdog(lockPath string, interval time.Duration) *Watchdog {
	return &Watchdog{interval: interval, lockPath: lockPath}
}

// Run blocks and watches. Returns when the lock is lost or ctx is done.
func (w *Watchdog) Run(ctx context.Context) error {
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			pid, err := w.readPID()
			if err != nil {
				return fmt.Errorf("watchdog: lock file missing or unreadable: %w", err)
			}
			if !isAlive(pid) {
				return fmt.Errorf("watchdog: process %d is dead", pid)
			}
		}
	}
}

func (w *Watchdog) readPID() (int, error) {
	data, err := os.ReadFile(w.lockPath)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(strings.TrimSpace(string(data)))
}
