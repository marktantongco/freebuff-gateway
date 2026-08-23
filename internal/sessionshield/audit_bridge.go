package sessionshield

import (
	"context"
	"log"
	"time"

	"github.com/marktantongco/freebuff-gateway/internal/auditlog"
)

// AuditBridge connects session shield events to the audit log store.
// It records lock acquisitions, takeover attempts, sandbox activity,
// and guardian lifecycle events.
type AuditBridge struct {
	store *auditlog.Store
}

// NewAuditBridge creates a bridge between session shield and audit logging.
func NewAuditBridge(store *auditlog.Store) *AuditBridge {
	return &AuditBridge{store: store}
}

// LockAcquired records a successful lock acquisition.
func (b *AuditBridge) LockAcquired(pid int, lockPath string) {
	b.store.Record(
		auditlog.CategoryLock,
		auditlog.SeverityInfo,
		"lock_acquired",
		"Session lock acquired — session protected from takeover",
		map[string]any{"pid": pid, "lock_path": lockPath},
	)
}

// LockRejected records a rejected lock attempt (takeover prevention).
func (b *AuditBridge) LockRejected(existingPID int, lockPath string) {
	b.store.Record(
		auditlog.CategoryTakeover,
		auditlog.SeverityCritical,
		"lock_rejected",
		"Duplicate instance rejected — another gateway is already running",
		map[string]any{"existing_pid": existingPID, "lock_path": lockPath},
	)
}

// LockReleased records a lock release.
func (b *AuditBridge) LockReleased(pid int) {
	b.store.Record(
		auditlog.CategoryLock,
		auditlog.SeverityInfo,
		"lock_released",
		"Session lock released",
		map[string]any{"pid": pid},
	)
}

// StaleLockCleaned records cleanup of a stale lock from a dead process.
func (b *AuditBridge) StaleLockCleaned(deadPID int, lockPath string) {
	b.store.Record(
		auditlog.CategoryLock,
		auditlog.SeverityWarning,
		"stale_lock_cleaned",
		"Removed stale lock from dead process",
		map[string]any{"dead_pid": deadPID, "lock_path": lockPath},
	)
}

// SandboxSpawned records a new sandbox container spawn.
func (b *AuditBridge) SandboxSpawned(id string, containerID string) {
	b.store.Record(
		auditlog.CategorySandbox,
		auditlog.SeverityInfo,
		"sandbox_spawned",
		"Process sandbox spawned for isolated request",
		map[string]any{"instance_id": id, "container_id": containerID},
	)
}

// SandboxRejected records a rejected sandbox spawn (max parallel).
func (b *AuditBridge) SandboxRejected(id string, reason string) {
	b.store.Record(
		auditlog.CategorySandbox,
		auditlog.SeverityWarning,
		"sandbox_rejected",
		"Sandbox spawn rejected: "+reason,
		map[string]any{"instance_id": id, "reason": reason},
	)
}

// SandboxStopped records a sandbox stop.
func (b *AuditBridge) SandboxStopped(id string) {
	b.store.Record(
		auditlog.CategorySandbox,
		auditlog.SeverityInfo,
		"sandbox_stopped",
		"Process sandbox stopped",
		map[string]any{"instance_id": id},
	)
}

// DockerAvailable records Docker availability status.
func (b *AuditBridge) DockerAvailable(image string, network string) {
	b.store.Record(
		auditlog.CategoryDocker,
		auditlog.SeverityInfo,
		"docker_available",
		"Docker sandbox available",
		map[string]any{"image": image, "network": network},
	)
}

// DockerUnavailable records Docker unavailability.
func (b *AuditBridge) DockerUnavailable(reason string) {
	b.store.Record(
		auditlog.CategoryDocker,
		auditlog.SeverityWarning,
		"docker_unavailable",
		"Docker sandbox disabled: "+reason,
		nil,
	)
}

// GuardianStarted records guardian process start.
func (b *AuditBridge) GuardianStarted(pid int) {
	b.store.Record(
		auditlog.CategoryGuardian,
		auditlog.SeverityInfo,
		"guardian_started",
		"Session guardian started — protecting gateway process",
		map[string]any{"pid": pid},
	)
}

// GuardianRestarted records a gateway restart by the guardian.
func (b *AuditBridge) GuardianRestarted(attempt int, reason string) {
	b.store.Record(
		auditlog.CategoryGuardian,
		auditlog.SeverityWarning,
		"guardian_restart",
		"Guardian restarting gateway process",
		map[string]any{"attempt": attempt, "reason": reason},
	)
}

// GuardianMaxRestarts records when the guardian gives up.
func (b *AuditBridge) GuardianMaxRestarts(max int) {
	b.store.Record(
		auditlog.CategoryGuardian,
		auditlog.SeverityCritical,
		"guardian_max_restarts",
		"Guardian exceeded maximum restart attempts",
		map[string]any{"max_restarts": max},
	)
}

// UnauthAccess records an unauthorized access attempt.
func (b *AuditBridge) UnauthAccess(remoteIP string, path string) {
	b.store.Record(
		auditlog.CategoryAuth,
		auditlog.SeverityCritical,
		"unauthorized_access",
		"Unauthorized access attempt detected",
		map[string]any{"remote_ip": remoteIP, "path": path},
	)
}

// PurgeOldEvents cleans up audit events older than the retention period.
func (b *AuditBridge) PurgeOldEvents(retention time.Duration) {
	n, err := b.store.Purge(context.Background(), retention)
	if err != nil {
		log.Printf("audit: purge failed: %v", err)
		return
	}
	if n > 0 {
		log.Printf("audit: purged %d old events", n)
	}
}
