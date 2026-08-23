package auditlog

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/marktantongco/freebuff-gateway/internal/storage"
)

func setupTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := storage.Open(":memory:")
	if err != nil {
		t.Fatalf("open test db: %v", err)
	}
	return db
}

func TestStoreRecordAndRecent(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	store, err := NewStore(db)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}

	// Record some events
	store.Record(CategoryLock, SeverityInfo, "lock_acquired", "Gateway started", map[string]any{"pid": 1234})
	store.Record(CategoryTakeover, SeverityCritical, "lock_rejected", "Duplicate instance rejected", map[string]any{"existing_pid": 1234})
	store.Record(CategorySandbox, SeverityInfo, "sandbox_spawned", "Container created", nil)

	events := store.Recent(10)
	if len(events) != 3 {
		t.Fatalf("expected 3 events, got %d", len(events))
	}

	// Most recent first
	if events[0].Action != "sandbox_spawned" {
		t.Fatalf("expected most recent to be sandbox_spawned, got %s", events[0].Action)
	}
}

func TestStoreByCategory(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	store, err := NewStore(db)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}

	store.Record(CategoryLock, SeverityInfo, "lock_acquired", "msg1", nil)
	store.Record(CategoryLock, SeverityInfo, "lock_released", "msg2", nil)
	store.Record(CategorySandbox, SeverityInfo, "sandbox_spawned", "msg3", nil)

	events := store.ByCategory(CategoryLock, 10)
	if len(events) != 2 {
		t.Fatalf("expected 2 lock events, got %d", len(events))
	}
}

func TestStoreBySeverity(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	store, err := NewStore(db)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}

	store.Record(CategoryLock, SeverityInfo, "lock_acquired", "msg1", nil)
	store.Record(CategoryTakeover, SeverityCritical, "lock_rejected", "msg2", nil)
	store.Record(CategoryGuardian, SeverityWarning, "guardian_restart", "msg3", nil)

	events := store.BySeverity(SeverityCritical, 10)
	if len(events) != 1 {
		t.Fatalf("expected 1 critical event, got %d", len(events))
	}
	if events[0].Action != "lock_rejected" {
		t.Fatalf("expected lock_rejected, got %s", events[0].Action)
	}
}

func TestStoreTakeoverAttempts(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	store, err := NewStore(db)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}

	store.Record(CategoryLock, SeverityInfo, "lock_acquired", "msg1", nil)
	store.Record(CategoryTakeover, SeverityCritical, "lock_rejected", "takeover attempt", nil)
	store.Record(CategoryTakeover, SeverityCritical, "unauthorized_access", "takeover attempt from outside", nil)

	events := store.TakeoverAttempts(10)
	if len(events) < 2 {
		t.Fatalf("expected at least 2 takeover events, got %d", len(events))
	}
}

func TestStoreStats(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	store, err := NewStore(db)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}

	store.Record(CategoryLock, SeverityInfo, "lock_acquired", "msg1", nil)
	store.Record(CategoryTakeover, SeverityCritical, "lock_rejected", "msg2", nil)

	stats := store.Stats()
	total := stats["total_events"].(int)
	if total != 2 {
		t.Fatalf("expected 2 total events, got %d", total)
	}

	critical := stats["critical_events"].(int)
	if critical != 1 {
		t.Fatalf("expected 1 critical event, got %d", critical)
	}
}

func TestStorePurge(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	store, err := NewStore(db)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}

	store.Record(CategoryLock, SeverityInfo, "lock_acquired", "msg1", nil)

	n, err := store.Purge(context.Background(), 1*time.Hour)
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if n != 0 {
		t.Fatalf("expected 0 purged (event is fresh), got %d", n)
	}

	// Events with old timestamps should be purged
	n, err = store.Purge(context.Background(), -1*time.Second) // purge everything older than now
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected 1 purged, got %d", n)
	}
}

func TestStoreMetadataJSON(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	store, err := NewStore(db)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}

	meta := map[string]any{"pid": 1234, "lock_path": "/tmp/test.lock"}
	store.Record(CategoryLock, SeverityInfo, "lock_acquired", "test", meta)

	events := store.Recent(1)
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}

	m, ok := events[0].Metadata.(map[string]any)
	if !ok {
		t.Fatalf("expected metadata map, got %T", events[0].Metadata)
	}
	if m["pid"] != float64(1234) { // JSON numbers are float64
		t.Fatalf("expected pid 1234, got %v", m["pid"])
	}
}
