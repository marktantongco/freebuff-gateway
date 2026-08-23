package auditlog

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"
)

// Severity represents the severity of an audit event.
type Severity string

const (
	SeverityInfo     Severity = "info"
	SeverityWarning  Severity = "warning"
	SeverityCritical Severity = "critical"
)

// Category represents the subsystem that generated the event.
type Category string

const (
	CategorySession     Category = "session"
	CategoryLock        Category = "lock"
	CategorySandbox     Category = "sandbox"
	CategoryGuardian    Category = "guardian"
	CategoryDocker      Category = "docker"
	CategoryTakeover    Category = "takeover"
	CategoryAuth        Category = "auth"
)

// Event represents a single audit log entry.
type Event struct {
	ID        int64     `json:"id"`
	Category  Category  `json:"category"`
	Severity  Severity  `json:"severity"`
	Action    string    `json:"action"`
	Message   string    `json:"message"`
	PID       int       `json:"pid,omitempty"`
	RemoteIP  string    `json:"remote_ip,omitempty"`
	Metadata  any       `json:"metadata,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// Store persists audit events to SQLite and provides query capabilities.
type Store struct {
	mu     sync.RWMutex
	db     *sql.DB
buffer     []*Event
	bufferSize int
}

// NewStore creates a new audit log store attached to the database.
func NewStore(db *sql.DB) (*Store, error) {
	s := &Store{
		db:          db,
		buffer:      make([]*Event, 0, 256),
		bufferSize:  1000,
	}

	// Create the audit_logs table
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS audit_logs (
		id            INTEGER PRIMARY KEY AUTOINCREMENT,
		category      TEXT NOT NULL,
		severity      TEXT NOT NULL,
		action        TEXT NOT NULL,
		message       TEXT NOT NULL,
		pid           INTEGER,
		remote_ip     TEXT,
		metadata_json TEXT,
		created_at    INTEGER NOT NULL
	)`); err != nil {
		return nil, fmt.Errorf("audit: create table: %w", err)
	}

	// Create indexes for efficient querying
	for _, idx := range []string{
		`CREATE INDEX IF NOT EXISTS idx_audit_logs_time ON audit_logs(created_at DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_audit_logs_category ON audit_logs(category, created_at DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_audit_logs_severity ON audit_logs(severity, created_at DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_audit_logs_action ON audit_logs(action, created_at DESC)`,
	} {
		if _, err := db.Exec(idx); err != nil {
			return nil, fmt.Errorf("audit: create index: %w", err)
		}
	}

	log.Printf("audit: store initialized")
	return s, nil
}

// Record writes an audit event to the database and in-memory buffer.
func (s *Store) Record(category Category, severity Severity, action, message string, metadata any) {
	s.RecordWithContext(context.Background(), category, severity, action, message, 0, "", metadata)
}

// RecordWithContext writes an audit event with additional context.
func (s *Store) RecordWithContext(ctx context.Context, category Category, severity Severity, action, message string, pid int, remoteIP string, metadata any) {
	now := time.Now()
	ts := now.Unix()

	var metaJSON string
	if metadata != nil {
		if data, err := json.Marshal(metadata); err == nil {
			metaJSON = string(data)
		}
	}

	// Write to database
	result, err := s.db.ExecContext(ctx,
		`INSERT INTO audit_logs (category, severity, action, message, pid, remote_ip, metadata_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		string(category), string(severity), action, message, pid, remoteIP, metaJSON, ts,
	)
	if err != nil {
		log.Printf("audit: write failed: %v", err)
		return
	}

	id, _ := result.LastInsertId()

	event := &Event{
		ID:        id,
		Category:  category,
		Severity:  severity,
		Action:    action,
		Message:   message,
		PID:       pid,
		RemoteIP:  remoteIP,
		Metadata:  metadata,
		CreatedAt: now,
	}

	// Add to in-memory buffer
	s.mu.Lock()
	s.buffer = append(s.buffer, event)
	if len(s.buffer) > s.bufferSize {
		s.buffer = s.buffer[len(s.buffer)-s.bufferSize:]
	}
	s.mu.Unlock()
}

// Recent returns the N most recent audit events.
func (s *Store) Recent(limit int) []*Event {
	if limit <= 0 {
		limit = 50
	}

	rows, err := s.db.Query(
		`SELECT id, category, severity, action, message, pid, remote_ip, metadata_json, created_at FROM audit_logs ORDER BY id DESC LIMIT ?`,
		limit,
	)
	if err != nil {
		log.Printf("audit: query failed: %v", err)
		return nil
	}
	defer rows.Close()

	return scanEvents(rows)
}

// ByCategory returns recent events filtered by category.
func (s *Store) ByCategory(category Category, limit int) []*Event {
	if limit <= 0 {
		limit = 50
	}

	rows, err := s.db.Query(
		`SELECT id, category, severity, action, message, pid, remote_ip, metadata_json, created_at FROM audit_logs WHERE category = ? ORDER BY id DESC LIMIT ?`,
		string(category), limit,
	)
	if err != nil {
		log.Printf("audit: query by category failed: %v", err)
		return nil
	}
	defer rows.Close()

	return scanEvents(rows)
}

// BySeverity returns recent events filtered by severity.
func (s *Store) BySeverity(severity Severity, limit int) []*Event {
	if limit <= 0 {
		limit = 50
	}

	rows, err := s.db.Query(
		`SELECT id, category, severity, action, message, pid, remote_ip, metadata_json, created_at FROM audit_logs WHERE severity = ? ORDER BY id DESC LIMIT ?`,
		string(severity), limit,
	)
	if err != nil {
		log.Printf("audit: query by severity failed: %v", err)
		return nil
	}
	defer rows.Close()

	return scanEvents(rows)
}

// TakeoverAttempts returns all events tagged as takeover attempts.
func (s *Store) TakeoverAttempts(limit int) []*Event {
	if limit <= 0 {
		limit = 50
	}

	rows, err := s.db.Query(
		`SELECT id, category, severity, action, message, pid, remote_ip, metadata_json, created_at FROM audit_logs WHERE category = ? OR action LIKE '%takeover%' OR action LIKE '%rejected%' OR severity = ? ORDER BY id DESC LIMIT ?`,
		string(CategoryTakeover), string(SeverityCritical), limit,
	)
	if err != nil {
		log.Printf("audit: query takeover attempts failed: %v", err)
		return nil
	}
	defer rows.Close()

	return scanEvents(rows)
}

// Stats returns aggregate statistics about audit events.
func (s *Store) Stats() map[string]any {
	stats := make(map[string]any)

	var total int
	s.db.QueryRow(`SELECT COUNT(*) FROM audit_logs`).Scan(&total)
	stats["total_events"] = total

	var criticalCount int
	s.db.QueryRow(`SELECT COUNT(*) FROM audit_logs WHERE severity = 'critical'`).Scan(&criticalCount)
	stats["critical_events"] = criticalCount

	var takeoverCount int
	s.db.QueryRow(`SELECT COUNT(*) FROM audit_logs WHERE category = 'takeover' OR action LIKE '%takeover%'`).Scan(&takeoverCount)
	stats["takeover_attempts"] = takeoverCount

	var rejectedCount int
	s.db.QueryRow(`SELECT COUNT(*) FROM audit_logs WHERE action LIKE '%rejected%'`).Scan(&rejectedCount)
	stats["rejected_attempts"] = rejectedCount

	// Events in last hour
	var lastHour int
	s.db.QueryRow(`SELECT COUNT(*) FROM audit_logs WHERE created_at > ?`, time.Now().Add(-time.Hour).Unix()).Scan(&lastHour)
	stats["events_last_hour"] = lastHour

	// Events in last 24h
	var last24h int
	s.db.QueryRow(`SELECT COUNT(*) FROM audit_logs WHERE created_at > ?`, time.Now().Add(-24*time.Hour).Unix()).Scan(&last24h)
	stats["events_last_24h"] = last24h

	// Category breakdown
	catRows, err := s.db.Query(`SELECT category, COUNT(*) FROM audit_logs GROUP BY category ORDER BY COUNT(*) DESC`)
	if err == nil {
		defer catRows.Close()
		categories := make(map[string]int)
		for catRows.Next() {
			var cat string
			var cnt int
			catRows.Scan(&cat, &cnt)
			categories[cat] = cnt
		}
		stats["by_category"] = categories
	}

	return stats
}

// Purge removes audit events older than the given retention period.
func (s *Store) Purge(ctx context.Context, retention time.Duration) (int64, error) {
	cutoff := time.Now().Add(-retention).Unix()
	result, err := s.db.ExecContext(ctx, `DELETE FROM audit_logs WHERE created_at < ?`, cutoff)
	if err != nil {
		return 0, fmt.Errorf("audit: purge: %w", err)
	}
	n, _ := result.RowsAffected()
	if n > 0 {
		log.Printf("audit: purged %d events older than %v", n, retention)
	}
	return n, nil
}

func scanEvents(rows *sql.Rows) []*Event {
	var events []*Event
	for rows.Next() {
		var e Event
		var metaJSON sql.NullString
		var cat, sev string
		var ts int64
	if err := rows.Scan(&e.ID, &cat, &sev, &e.Action, &e.Message, &e.PID, &e.RemoteIP, &metaJSON, &ts); err != nil {
			continue
		}
		e.Category = Category(cat)
		e.Severity = Severity(sev)
		if metaJSON.Valid && metaJSON.String != "" {
			var m any
			if json.Unmarshal([]byte(metaJSON.String), &m) == nil {
			e.Metadata = m
		}
	}
	e.CreatedAt = time.Unix(ts, 0)
	events = append(events, &e)
}
	return events
}
