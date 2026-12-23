package relay

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/go-sql-driver/mysql"
)

const MaxAttempts = 5

var (
	ErrConflict = errors.New("event identifier already used for different content")
	ErrNotFound = errors.New("event not found")
	ErrState    = errors.New("event cannot be retried in its current state")
)

type Event struct {
	ID          int64     `json:"id"`
	Source      string    `json:"source"`
	EventID     string    `json:"event_id"`
	Kind        string    `json:"kind"`
	Payload     string    `json:"payload"`
	Destination string    `json:"destination"`
	Status      string    `json:"status"`
	Attempts    int       `json:"attempts"`
	Limit       int       `json:"limit"`
	Due         time.Time `json:"due"`
	Created     time.Time `json:"created"`
	Updated     time.Time `json:"updated"`
}

type Attempt struct {
	Number     int        `json:"number"`
	Status     string     `json:"status"`
	HTTPCode   int        `json:"http_code"`
	Error      string     `json:"error"`
	DNS        int64      `json:"dns_ms"`
	TCP        int64      `json:"tcp_ms"`
	TLS        int64      `json:"tls_ms"`
	Duration   int64      `json:"duration_ms"`
	Bytes      int64      `json:"response_bytes"`
	Started    time.Time  `json:"started"`
	Ended      *time.Time `json:"ended"`
	retryAfter time.Duration
}

type Store struct{ DB *sql.DB }

func (s Store) Migrate(ctx context.Context) error {
	statements := []string{
		`CREATE TABLE IF NOT EXISTS events (
			id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
			source VARCHAR(80) NOT NULL, event_id VARCHAR(120) NOT NULL,
			kind VARCHAR(100) NOT NULL, payload MEDIUMTEXT NOT NULL,
			payload_hash CHAR(64) NOT NULL, destination VARCHAR(80) NOT NULL,
			status VARCHAR(20) NOT NULL DEFAULT 'pending',
			attempts INT NOT NULL DEFAULT 0, max_attempts INT NOT NULL DEFAULT 5,
			due_at DATETIME(6) NOT NULL, lease_until DATETIME(6) NULL,
			created_at DATETIME(6) NOT NULL, updated_at DATETIME(6) NOT NULL,
			UNIQUE KEY event_identity (source,event_id),
			KEY queue (status,due_at), KEY leases (status,lease_until)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,
		`CREATE TABLE IF NOT EXISTS attempts (
			event_id BIGINT NOT NULL, number INT NOT NULL, status VARCHAR(20) NOT NULL,
			http_code INT NOT NULL DEFAULT 0,error TEXT NOT NULL,
			dns_ms BIGINT NOT NULL DEFAULT 0,tcp_ms BIGINT NOT NULL DEFAULT 0,tls_ms BIGINT NOT NULL DEFAULT 0,
			duration_ms BIGINT NOT NULL DEFAULT 0,response_bytes BIGINT NOT NULL DEFAULT 0,
			started_at DATETIME(6) NOT NULL, ended_at DATETIME(6) NULL,
			PRIMARY KEY(event_id,number),
			FOREIGN KEY (event_id) REFERENCES events(id) ON DELETE CASCADE
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,
	}
	for _, statement := range statements {
		if _, err := s.DB.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}

func (s Store) Enqueue(ctx context.Context, e Event) (Event, bool, error) {
	digest := sha256.Sum256([]byte(e.Kind + "\x00" + e.Destination + "\x00" + e.Payload))
	hash := hex.EncodeToString(digest[:])
	now := time.Now().UTC()
	result, err := s.DB.ExecContext(ctx, `INSERT INTO events
		(source,event_id,kind,payload,payload_hash,destination,status,due_at,created_at,updated_at)
		VALUES (?,?,?,?,?,?,'pending',?,?,?)`, e.Source, e.EventID, e.Kind, e.Payload, hash, e.Destination, now, now, now)
	inserted := false
	if err != nil {
		var driverError *mysql.MySQLError
		if !errors.As(err, &driverError) || driverError.Number != 1062 {
			return Event{}, false, err
		}
	} else {
		n, err := result.RowsAffected()
		if err != nil {
			return Event{}, false, err
		}
		inserted = n == 1
	}
	var id int64
	var existing string
	err = s.DB.QueryRowContext(ctx, "SELECT id,payload_hash FROM events WHERE source=? AND event_id=?", e.Source, e.EventID).Scan(&id, &existing)
	if err != nil {
		return Event{}, false, err
	}
	if existing != hash {
		return Event{}, false, ErrConflict
	}
	stored, err := s.Get(ctx, id)
	return stored, inserted, err
}

const eventColumns = "id,source,event_id,kind,payload,destination,status,attempts,max_attempts,due_at,created_at,updated_at"

type scanner interface{ Scan(...any) error }

func scanEvent(row scanner) (Event, error) {
	var e Event
	err := row.Scan(&e.ID, &e.Source, &e.EventID, &e.Kind, &e.Payload, &e.Destination, &e.Status, &e.Attempts, &e.Limit, &e.Due, &e.Created, &e.Updated)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrNotFound
	}
	return e, err
}

func (s Store) Get(ctx context.Context, id int64) (Event, error) {
	return scanEvent(s.DB.QueryRowContext(ctx, "SELECT "+eventColumns+" FROM events WHERE id=?", id))
}

type eventQuery struct {
	Status string
	Search string
	Before int64
	Limit  int
}

func (s Store) List(ctx context.Context, filter eventQuery) ([]Event, int64, error) {
	// Exclude payload data in SQL so dashboard polling does not transfer it.
	query := "SELECT id,source,event_id,kind,'',destination,status,attempts,max_attempts,due_at,created_at,updated_at FROM events WHERE 1=1"
	var args []any
	if filter.Status != "" {
		query += " AND status=?"
		args = append(args, filter.Status)
	}
	if filter.Before > 0 {
		query += " AND id<?"
		args = append(args, filter.Before)
	}
	if filter.Search != "" {
		query += " AND LOCATE(LOWER(?),LOWER(CONCAT_WS(' ',event_id,kind,source)))>0"
		args = append(args, filter.Search)
	}
	args = append(args, filter.Limit+1)
	rows, err := s.DB.QueryContext(ctx, query+" ORDER BY id DESC LIMIT ?", args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out := []Event{}
	for rows.Next() {
		e, err := scanEvent(rows)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, e)
	}
	var next int64
	if len(out) > filter.Limit {
		out = out[:filter.Limit]
		next = out[len(out)-1].ID
	}
	return out, next, rows.Err()
}

func (s Store) Attempts(ctx context.Context, id int64) ([]Attempt, error) {
	rows, err := s.DB.QueryContext(ctx, `SELECT number,status,http_code,error,dns_ms,tcp_ms,tls_ms,duration_ms,response_bytes,started_at,ended_at
		FROM attempts WHERE event_id=? ORDER BY number DESC`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Attempt{}
	for rows.Next() {
		var a Attempt
		if err := rows.Scan(&a.Number, &a.Status, &a.HTTPCode, &a.Error, &a.DNS, &a.TCP, &a.TLS, &a.Duration, &a.Bytes, &a.Started, &a.Ended); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s Store) Claim(ctx context.Context, now time.Time, lease time.Duration) (Event, bool, error) {
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Event{}, false, err
	}
	defer tx.Rollback()
	// Reap any exhausted crashed attempts before selecting a new claim.
	if _, err := tx.ExecContext(ctx, `UPDATE attempts a JOIN events e ON a.event_id=e.id AND a.number=e.attempts
		SET a.status='interrupted',a.error='worker lease expired',a.ended_at=?,e.status='dead',e.lease_until=NULL,e.updated_at=?
		WHERE e.status='delivering' AND e.lease_until<=? AND e.attempts>=e.max_attempts`, now, now, now); err != nil {
		return Event{}, false, err
	}
	e, err := scanEvent(tx.QueryRowContext(ctx, "SELECT "+eventColumns+` FROM events
		WHERE attempts<max_attempts AND ((status IN ('pending','retrying') AND due_at<=?) OR (status='delivering' AND lease_until<=?))
		ORDER BY due_at,id LIMIT 1 FOR UPDATE SKIP LOCKED`, now, now))
	if errors.Is(err, ErrNotFound) {
		return Event{}, false, tx.Commit()
	}
	if err != nil {
		return Event{}, false, err
	}
	if e.Status == "delivering" {
		if _, err = tx.ExecContext(ctx, "UPDATE attempts SET status='interrupted',error='worker lease expired',ended_at=? WHERE event_id=? AND number=? AND status='delivering'", now, e.ID, e.Attempts); err != nil {
			return Event{}, false, err
		}
	}
	e.Attempts++
	e.Status = "delivering"
	if _, err = tx.ExecContext(ctx, "UPDATE events SET status='delivering',attempts=?,lease_until=?,updated_at=? WHERE id=?", e.Attempts, now.Add(lease), now, e.ID); err != nil {
		return Event{}, false, err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO attempts(event_id,number,status,error,started_at) VALUES (?,?,'delivering','',?)", e.ID, e.Attempts, now); err != nil {
		return Event{}, false, err
	}
	return e, true, tx.Commit()
}

func (s Store) Finish(ctx context.Context, e Event, a Attempt, now time.Time, delay time.Duration) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	status := "delivered"
	due := now
	if a.Status != "delivered" {
		status = "dead"
		if a.Status == "retryable" && e.Attempts < e.Limit {
			status = "retrying"
			due = now.Add(delay)
		}
	}
	result, err := tx.ExecContext(ctx, "UPDATE events SET status=?,due_at=?,lease_until=NULL,updated_at=? WHERE id=? AND attempts=? AND status='delivering'", status, due, now, e.ID, e.Attempts)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrState
	} // stale worker may not complete a newer claim
	result, err = tx.ExecContext(ctx, `UPDATE attempts SET status=?,http_code=?,error=?,dns_ms=?,tcp_ms=?,tls_ms=?,duration_ms=?,response_bytes=?,ended_at=? WHERE event_id=? AND number=? AND status='delivering'`,
		a.Status, a.HTTPCode, a.Error, a.DNS, a.TCP, a.TLS, a.Duration, a.Bytes, now, e.ID, e.Attempts)
	if err != nil {
		return err
	}
	n, err = result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrState
	}
	return tx.Commit()
}

func (s Store) Retry(ctx context.Context, id int64) error {
	now := time.Now().UTC()
	result, err := s.DB.ExecContext(ctx, "UPDATE events SET status='pending',max_attempts=attempts+?,due_at=?,updated_at=? WHERE id=? AND status='dead'", MaxAttempts, now, now, id)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrState
	}
	return nil
}

func (s Store) Stats(ctx context.Context) (map[string]int, error) {
	out := map[string]int{"pending": 0, "delivering": 0, "retrying": 0, "delivered": 0, "dead": 0}
	rows, err := s.DB.QueryContext(ctx, "SELECT status,COUNT(*) FROM events GROUP BY status")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var k string
		var v int
		if err := rows.Scan(&k, &v); err != nil {
			return nil, err
		}
		out[k] = v
	}
	return out, rows.Err()
}

type queueMetrics struct {
	Ready             int64
	OldestReadySecond int64
	ExpiredLeases     int64
}

func (s Store) queueMetrics(ctx context.Context, now time.Time) (queueMetrics, error) {
	var metrics queueMetrics
	err := s.DB.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(TIMESTAMPDIFF(SECOND,MIN(due_at),?),0),
		(SELECT COUNT(*) FROM events WHERE status='delivering' AND lease_until<=?)
		FROM events WHERE status IN ('pending','retrying') AND due_at<=?`, now, now, now).
		Scan(&metrics.Ready, &metrics.OldestReadySecond, &metrics.ExpiredLeases)
	return metrics, err
}

func (s Store) Check(ctx context.Context) error {
	if err := s.DB.PingContext(ctx); err != nil {
		return fmt.Errorf("database unavailable: %w", err)
	}
	return nil
}
