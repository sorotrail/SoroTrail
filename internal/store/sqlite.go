package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite"
)

// SQLite implements Store on a pure-Go SQLite database via modernc.org/sqlite.
// It uses WAL journal mode and a 5-second busy timeout to allow concurrent
// readers during ingestion writes.
type SQLite struct {
	db                        *sql.DB
	maxSparseFilterLedgerSpan atomic.Int64
	fieldEncryptor            atomic.Pointer[FieldEncryptor]
}

// SetFieldEncryptor configures the FieldEncryptor used to encrypt and decrypt
// sensitive columns at rest (such as subscriptions.secret).
func (s *SQLite) SetFieldEncryptor(enc *FieldEncryptor) {
	if s == nil {
		return
	}
	s.fieldEncryptor.Store(enc)
}

// FieldEncryptor returns the configured FieldEncryptor, or nil if field-level
// encryption is not enabled.
func (s *SQLite) FieldEncryptor() *FieldEncryptor {
	if s == nil {
		return nil
	}
	return s.fieldEncryptor.Load()
}

// VerifyEncryptionReadiness checks stored subscriptions.secret rows at startup
// to verify that if any encrypted rows exist, the configured FieldEncryptor
// contains every required key version and can authenticate a sample row for each.
func (s *SQLite) VerifyEncryptionReadiness(ctx context.Context) error {
	return VerifySQLStoreEncryptionReadiness(ctx, s.db, s.FieldEncryptor())
}

// RotateSubscriptionsEncryption scans subscriptions.secret in bounded batches,
// encrypting legacy plaintext rows and re-encrypting rows on older key versions
// to the active key version with fresh random nonces.
func (s *SQLite) RotateSubscriptionsEncryption(ctx context.Context, batchSize int) (EncryptionRotationStats, error) {
	return RotateSQLSubscriptionsEncryption(ctx, s.db, s.FieldEncryptor(), batchSize)
}

// SetMaxSparseFilterLedgerSpan configures the maximum ledger span allowed
// when querying sparse JSONB topic filters on SQLite.QueryEvents.
func (s *SQLite) SetMaxSparseFilterLedgerSpan(maxSpan int64) {
	if s == nil {
		return
	}
	s.maxSparseFilterLedgerSpan.Store(maxSpan)
}

// MaxSparseFilterLedgerSpan returns the currently configured maximum ledger
// span for sparse JSONB topic filters.
func (s *SQLite) MaxSparseFilterLedgerSpan() int64 {
	if s == nil {
		return 0
	}
	return s.maxSparseFilterLedgerSpan.Load()
}

var _ Store = (*SQLite)(nil)

// OpenSQLite opens the database named by a sqlite:, sqlite3: or file: URL for
// a serving process. WAL mode lets API reads proceed while the ingester
// writes, and the busy timeout makes a second writer wait instead of failing
// with SQLITE_BUSY. The caller closes the returned DB.
func OpenSQLite(ctx context.Context, databaseURL string) (*sql.DB, error) {
	dsn := parseSQLiteDSN(databaseURL)
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	db, err := sql.Open("sqlite", dsn+sep+"_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)")
	if err != nil {
		return nil, fmt.Errorf("opening sqlite: %w", err)
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("opening sqlite: %w", err)
	}
	return db, nil
}

// NewSQLite wraps a *sql.DB opened with the "sqlite" driver. The caller
// owns the DB's lifecycle and pragma settings; see OpenSQLite.
func NewSQLite(db *sql.DB) *SQLite {
	slog.Info("sqlite store initialized, quota enforcement is single-node in-process by definition")
	return &SQLite{db: db}
}

func (s *SQLite) checkAPIKeysTable(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, "SELECT 1 FROM api_keys LIMIT 1")
	if err != nil {
		return fmt.Errorf("sqlite: %w: %v", ErrUnsupported, err)
	}
	return nil
}

func (s *SQLite) CreateAPIKey(ctx context.Context, key APIKey) (APIKey, error) {
	if err := s.checkAPIKeysTable(ctx); err != nil {
		return APIKey{}, err
	}
	query := `INSERT INTO api_keys (name, prefix, key_hash, scopes, created_at, revoked_at) VALUES (?, ?, ?, ?, ?, ?)`
	createdAt := key.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now()
	}
	var revokedAt any
	if key.RevokedAt != nil {
		revokedAt = *key.RevokedAt
	}
	scopesJSON := "[]"
	res, err := s.db.ExecContext(ctx, query, key.Name, key.Prefix, key.KeyHash, scopesJSON, createdAt, revokedAt)
	if err != nil {
		return APIKey{}, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return APIKey{}, err
	}
	key.ID = id
	key.CreatedAt = createdAt
	return key, nil
}

func (s *SQLite) GetAPIKey(ctx context.Context, id int64) (APIKey, error) {
	if err := s.checkAPIKeysTable(ctx); err != nil {
		return APIKey{}, err
	}
	query := `SELECT id, name, prefix, key_hash, created_at, revoked_at FROM api_keys WHERE id = ?`
	row := s.db.QueryRowContext(ctx, query, id)
	var k APIKey
	var revokedAt sql.NullTime
	err := row.Scan(&k.ID, &k.Name, &k.Prefix, &k.KeyHash, &k.CreatedAt, &revokedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return APIKey{}, ErrNotFound
	}
	if err != nil {
		return APIKey{}, err
	}
	if revokedAt.Valid {
		t := revokedAt.Time
		k.RevokedAt = &t
	}
	return k, nil
}

func (s *SQLite) LookupAPIKeyByPrefix(ctx context.Context, prefix string) (APIKey, error) {
	if err := s.checkAPIKeysTable(ctx); err != nil {
		return APIKey{}, err
	}
	query := `SELECT id, name, prefix, key_hash, created_at, revoked_at FROM api_keys WHERE prefix = ? AND revoked_at IS NULL`
	row := s.db.QueryRowContext(ctx, query, prefix)
	var k APIKey
	var revokedAt sql.NullTime
	err := row.Scan(&k.ID, &k.Name, &k.Prefix, &k.KeyHash, &k.CreatedAt, &revokedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return APIKey{}, ErrNotFound
	}
	if err != nil {
		return APIKey{}, err
	}
	if revokedAt.Valid {
		t := revokedAt.Time
		k.RevokedAt = &t
	}
	return k, nil
}

func (s *SQLite) ListAPIKeys(ctx context.Context) ([]APIKey, error) {
	if err := s.checkAPIKeysTable(ctx); err != nil {
		return nil, err
	}
	query := `SELECT id, name, prefix, key_hash, created_at, revoked_at FROM api_keys ORDER BY id DESC`
	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var keys []APIKey
	for rows.Next() {
		var k APIKey
		var revokedAt sql.NullTime
		if err := rows.Scan(&k.ID, &k.Name, &k.Prefix, &k.KeyHash, &k.CreatedAt, &revokedAt); err != nil {
			return nil, err
		}
		if revokedAt.Valid {
			t := revokedAt.Time
			k.RevokedAt = &t
		}
		keys = append(keys, k)
	}
	return keys, rows.Err()
}

func (s *SQLite) RevokeAPIKey(ctx context.Context, id int64) error {
	if err := s.checkAPIKeysTable(ctx); err != nil {
		return err
	}
	query := `UPDATE api_keys SET revoked_at = ? WHERE id = ? AND revoked_at IS NULL`
	res, err := s.db.ExecContext(ctx, query, time.Now(), id)
	if err != nil {
		return err
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrNotFound
	}
	return nil
}

const eventColumnsSQLite = `network, id, contract_id, ledger, type, tx_hash, tx_index, op_index,
	in_successful_call, topics, value, created_at, topics_xdr, value_xdr`

func (s *SQLite) UpsertEvents(ctx context.Context, events []Event) (int64, error) {
	if len(events) == 0 {
		return 0, nil
	}
	return s.upsertEvents(ctx, events, false)
}

func (s *SQLite) upsertEvents(ctx context.Context, events []Event, onUpdate bool) (int64, error) {
	if len(events) == 0 {
		return 0, nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	conflict := "ON CONFLICT (network, id) DO NOTHING"
	if onUpdate {
		conflict = `ON CONFLICT (network, id) DO UPDATE SET
			contract_id        = excluded.contract_id,
			ledger             = excluded.ledger,
			type               = excluded.type,
			tx_hash            = excluded.tx_hash,
			tx_index           = excluded.tx_index,
			op_index           = excluded.op_index,
			in_successful_call = excluded.in_successful_call,
			topics             = excluded.topics,
			value              = excluded.value,
			created_at         = excluded.created_at,
			topics_xdr         = COALESCE(excluded.topics_xdr, topics_xdr),
			value_xdr          = COALESCE(excluded.value_xdr, value_xdr)`
	}

	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO events (`+eventColumnsSQLite+`)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`+conflict)
	if err != nil {
		return 0, fmt.Errorf("prepare upsert: %w", err)
	}
	defer stmt.Close()

	var affected int64
	for _, e := range events {
		res, err := stmt.ExecContext(ctx,
			e.Network, e.ID, e.ContractID, e.Ledger, e.Type, e.TxHash, e.TxIndex,
			e.OpIndex, e.InSuccessfulCall, e.Topics, e.Value, formatTime(e.CreatedAt),
			nullableXDRTopics(e.RawTopicXDR), nullableText(e.RawValueXDR),
		)
		if err != nil {
			return affected, fmt.Errorf("inserting event %s: %w", e.ID, err)
		}
		n, _ := res.RowsAffected()
		affected += n
	}

	if err := tx.Commit(); err != nil {
		return affected, fmt.Errorf("commit upsert: %w", err)
	}
	return affected, nil
}

func (s *SQLite) UpsertAddressRefs(ctx context.Context, refs []AddressRef) error {
	for _, r := range refs {
		_, err := s.db.ExecContext(ctx, `
			INSERT INTO event_addresses (address, event_id, role)
			VALUES (?, ?, ?)
			ON CONFLICT (address, event_id, role) DO NOTHING`,
			r.Address, r.EventID, r.Role)
		if err != nil {
			return fmt.Errorf("upserting address refs: %w", err)
		}
	}
	return nil
}

func (s *SQLite) ReplaceEventsInRange(ctx context.Context, events []Event, fromLedger, toLedger int64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	kept, err := rawXDRInRangeSQLite(ctx, tx, fromLedger, toLedger)
	if err != nil {
		return err
	}

	if _, err := tx.ExecContext(ctx,
		`DELETE FROM events WHERE ledger >= ? AND ledger <= ?`, fromLedger, toLedger); err != nil {
		return fmt.Errorf("deleting events in ledger range [%d,%d]: %w", fromLedger, toLedger, err)
	}

	if len(events) > 0 {
		events = restoreRawXDR(events, kept)
		if _, err := s.upsertEventsTx(ctx, tx, events, true); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit replace: %w", err)
	}
	return nil
}

func (s *SQLite) upsertEventsTx(ctx context.Context, tx *sql.Tx, events []Event, onUpdate bool) (int64, error) {
	conflict := "ON CONFLICT (network, id) DO NOTHING"
	if onUpdate {
		conflict = `ON CONFLICT (network, id) DO UPDATE SET
			contract_id        = excluded.contract_id,
			ledger             = excluded.ledger,
			type               = excluded.type,
			tx_hash            = excluded.tx_hash,
			tx_index           = excluded.tx_index,
			op_index           = excluded.op_index,
			in_successful_call = excluded.in_successful_call,
			topics             = excluded.topics,
			value              = excluded.value,
			created_at         = excluded.created_at,
			topics_xdr         = COALESCE(excluded.topics_xdr, topics_xdr),
			value_xdr          = COALESCE(excluded.value_xdr, value_xdr)`
	}

	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO events (`+eventColumnsSQLite+`)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`+conflict)
	if err != nil {
		return 0, fmt.Errorf("prepare upsert tx: %w", err)
	}
	defer stmt.Close()

	var affected int64
	for _, e := range events {
		res, err := stmt.ExecContext(ctx,
			defaultNetwork(e.Network), e.ID, e.ContractID, e.Ledger, e.Type, e.TxHash, e.TxIndex,
			e.OpIndex, e.InSuccessfulCall, e.Topics, e.Value, formatTime(e.CreatedAt),
			nullableXDRTopics(e.RawTopicXDR), nullableText(e.RawValueXDR),
		)
		if err != nil {
			return affected, fmt.Errorf("inserting event %s: %w", e.ID, err)
		}
		n, _ := res.RowsAffected()
		affected += n
	}
	return affected, nil
}

func rawXDRInRangeSQLite(ctx context.Context, tx *sql.Tx, fromLedger, toLedger int64) (map[string]rawXDR, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT id, topics_xdr, value_xdr
		FROM events
		WHERE ledger >= ? AND ledger <= ?
		  AND (topics_xdr IS NOT NULL OR value_xdr IS NOT NULL)`,
		fromLedger, toLedger)
	if err != nil {
		return nil, fmt.Errorf("reading raw XDR in ledger range [%d,%d]: %w", fromLedger, toLedger, err)
	}
	defer rows.Close()

	kept := map[string]rawXDR{}
	for rows.Next() {
		var (
			id        string
			rawTopics *string
			rawValue  sql.NullString
		)
		if err := rows.Scan(&id, &rawTopics, &rawValue); err != nil {
			return nil, fmt.Errorf("scanning raw XDR: %w", err)
		}
		r := rawXDR{}
		if rawTopics != nil {
			_ = json.Unmarshal([]byte(*rawTopics), &r.topics)
		}
		if rawValue.Valid {
			r.value = rawValue.String
		}
		kept[id] = r
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading raw XDR rows: %w", err)
	}
	return kept, nil
}

func (s *SQLite) GetEvent(ctx context.Context, id string, _ Scope) (Event, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+eventColumnsSQLite+` FROM events WHERE id = ?`, id)
	e, err := scanEventSQLite(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Event{}, ErrNotFound
	}
	return e, err
}

func (s *SQLite) EventExists(ctx context.Context, id string, _ Scope) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM events WHERE id = ?`, id).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("checking event existence: %w", err)
	}
	return true, nil
}

func (s *SQLite) GetEventsByTxHash(ctx context.Context, txHash, excludeID string) ([]Event, error) {
	query := "SELECT " + eventColumnsSQLite + " FROM events WHERE tx_hash = ?"
	args := []any{txHash}
	if excludeID != "" {
		query += " AND id != ?"
		args = append(args, excludeID)
	}
	query += " ORDER BY id ASC"

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("querying events by tx hash: %w", err)
	}
	defer rows.Close()

	var events []Event
	for rows.Next() {
		e, err := scanEventSQLite(rows)
		if err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading events by tx hash: %w", err)
	}
	return events, nil
}

func (s *SQLite) QueryEvents(ctx context.Context, f EventFilter) ([]Event, string, error) {
	if err := ValidateSparseFilterRange(f, s.MaxSparseFilterLedgerSpan()); err != nil {
		return nil, "", err
	}
	if !ValidOrderBy(f.OrderBy) {
		return nil, "", fmt.Errorf("unsupported order_by %q", f.OrderBy)
	}

	limit := f.Limit
	if limit <= 0 {
		limit = DefaultQueryLimit
	}
	if limit > MaxQueryLimit {
		limit = MaxQueryLimit
	}

	if !ValidOrderBy(f.OrderBy) {
		return nil, "", fmt.Errorf("%w: unsupported order_by %q", ErrInvalidCursor, f.OrderBy)
	}

	var (
		where []string
		args  []any
	)
	arg := func(v any) string {
		args = append(args, v)
		return "?"
	}
	if len(f.Scope.Contracts()) > 0 {
		contracts := f.Scope.Contracts()
		ph := make([]string, 0, len(contracts))
		for _, cid := range contracts {
			ph = append(ph, arg(cid))
		}
		where = append(where, "contract_id IN ("+strings.Join(ph, ", ")+")")
	}
	if f.Network != "" {
		where = append(where, "network = "+arg(defaultNetwork(f.Network)))
	}
	if len(f.ContractIDs) > 0 {
		ids := f.ContractIDs
		if f.ContractID != "" {
			has := false
			for _, id := range ids {
				if id == f.ContractID {
					has = true
					break
				}
			}
			if !has {
				ids = append(ids, f.ContractID)
			}
		}
		ph := make([]string, 0, len(ids))
		for _, id := range ids {
			ph = append(ph, arg(id))
		}
		where = append(where, "contract_id IN ("+strings.Join(ph, ", ")+")")
	} else if f.ContractID != "" {
		where = append(where, "contract_id = "+arg(f.ContractID))
	}
	if f.ContractIDPrefix != "" {
		where = append(where, "contract_id LIKE "+arg(f.ContractIDPrefix+"%"))
	}
	if len(f.Types) > 0 {
		// SQLite has no ANY(); expand to an IN list.
		ph := make([]string, 0, len(f.Types))
		for _, t := range f.Types {
			ph = append(ph, arg(t))
		}
		where = append(where, "type IN ("+strings.Join(ph, ", ")+")")
	}
	if f.TxHash != "" {
		where = append(where, "tx_hash = "+arg(f.TxHash))
	}
	if f.InSuccessfulCall != nil {
		where = append(where, "in_successful_call = "+arg(*f.InSuccessfulCall))
	}
	if len(f.Topic) > 0 {
		where = append(where, topicContainsExpr(arg(f.Topic)))
	}
	if len(f.TopicContains) > 0 {
		tc := f.TopicContains
		var arr []json.RawMessage
		if json.Unmarshal(tc, &arr) == nil {
			for _, elem := range arr {
				where = append(where, topicContainsExpr(arg(elem)))
			}
		} else {
			where = append(where, "1=0")
		}
	}
	for i, topic := range []json.RawMessage{f.Topic0, f.Topic1, f.Topic2, f.Topic3} {
		if len(topic) == 0 {
			continue
		}
		where = append(where, fmt.Sprintf("json_extract(topics, '$[%d]') = json(?)", i))
		args = append(args, string(topic))
	}
	if f.FromLedger > 0 {
		where = append(where, "ledger >= "+arg(f.FromLedger))
	}
	if f.ToLedger > 0 {
		where = append(where, "ledger <= "+arg(f.ToLedger))
	}
	if !f.FromTime.IsZero() {
		where = append(where, "created_at >= "+arg(formatTime(f.FromTime)))
	}
	if !f.ToTime.IsZero() {
		where = append(where, "created_at <= "+arg(formatTime(f.ToTime)))
	}

	orderDir := "ASC"
	cursorOp := ">"
	ledgerBoundOp := ">="
	if f.Order == "desc" {
		orderDir = "DESC"
		cursorOp = "<"
		ledgerBoundOp = "<="
	}
	orderCols := "id " + orderDir
	if f.OrderBy != "" && f.OrderBy != OrderByID {
		orderCols = f.OrderBy + " " + orderDir + ", id " + orderDir
	}

	if f.Cursor != "" {
		switch f.OrderBy {
		case "", OrderByID:
			cursorID, err := DecodeEventIDCursorForBackend(CursorBackendSQLite, f.Cursor)
			if err != nil {
				return nil, "", err
			}
			if cursorLedger, ok := CursorLedger(cursorID); ok {
				if (f.FromLedger <= 0 || cursorLedger >= f.FromLedger) &&
					(f.ToLedger <= 0 || cursorLedger <= f.ToLedger) {
					where = append(where, "ledger "+ledgerBoundOp+" "+arg(cursorLedger))
				}
			}
			where = append(where, "id "+cursorOp+" "+arg(cursorID))
		default:
			sortValue, id, err := decodeCompositeCursorForBackend(CursorBackendSQLite, f.Cursor)
			if err != nil {
				return nil, "", err
			}
			switch f.OrderBy {
			case OrderByLedger:
				cursorLedger, perr := strconv.ParseInt(sortValue, 10, 64)
				if perr != nil {
					return nil, "", fmt.Errorf("%w: %w: ledger cursor sort value is not an integer", ErrInvalidCursor, ErrStaleCursor)
				}
				where = append(where, "ledger "+ledgerBoundOp+" "+arg(cursorLedger))
				where = append(where, fmt.Sprintf("(ledger, id) %s (%s, %s)",
					cursorOp, arg(cursorLedger), arg(id)))
			case OrderByCreatedAt:
				t, perr := time.Parse(time.RFC3339Nano, sortValue)
				if perr != nil {
					return nil, "", fmt.Errorf("%w: %w: created_at cursor sort value is not RFC3339Nano", ErrInvalidCursor, ErrStaleCursor)
				}
				formatted := formatTime(t)
				where = append(where, "created_at "+ledgerBoundOp+" "+arg(formatted))
				where = append(where, fmt.Sprintf("(created_at, id) %s (%s, %s)",
					cursorOp, arg(formatted), arg(id)))
			}
		}
	}

	query := `SELECT ` + eventColumnsSQLite + ` FROM events`
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	query += " ORDER BY " + orderCols + " LIMIT " + arg(limit+1)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, "", fmt.Errorf("querying events: %w", err)
	}
	defer rows.Close()

	events := make([]Event, 0, limit)
	for rows.Next() {
		e, err := scanEventSQLite(rows)
		if err != nil {
			return nil, "", err
		}
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("reading events: %w", err)
	}

	next := ""
	if len(events) > limit {
		events = events[:limit]
		next = EncodeCursorForBackend(CursorBackendSQLite, f.OrderBy, events[limit-1])
	}
	return events, next, nil
}

// topicContainsExpr returns a SQLite expression that checks if the topics
// JSON array contains a JSON element that structurally equals the given value.
func topicContainsExpr(placeholder string) string {
	return fmt.Sprintf(`json_type(topics) = 'array' AND EXISTS (
		SELECT 1 FROM json_each(topics) AS _te WHERE json(_te.value) = json(%s)
	)`, placeholder)
}

func (s *SQLite) AggregateEvents(ctx context.Context, f EventFilter, bucket string) ([]AggregateBucket, error) {
	f.Cursor = ""
	f.Order = ""
	f.OrderBy = ""
	f.Limit = 0

	var (
		where []string
		args  []any
	)
	arg := func(v any) string {
		args = append(args, v)
		return "?"
	}
	if f.ContractID != "" {
		where = append(where, "contract_id = "+arg(f.ContractID))
	}
	if len(f.Types) > 0 {
		where = append(where, sqliteTypeIn("type", f.Types, arg))
	}
	if len(f.Topic) > 0 {
		where = append(where, topicContainsExpr(arg(f.Topic)))
	}
	if len(f.TopicContains) > 0 {
		tc := f.TopicContains
		var arr []json.RawMessage
		if json.Unmarshal(tc, &arr) == nil {
			for _, elem := range arr {
				where = append(where, topicContainsExpr(arg(elem)))
			}
		} else {
			where = append(where, "1=0")
		}
	}
	for i, topic := range []json.RawMessage{f.Topic0, f.Topic1, f.Topic2, f.Topic3} {
		if len(topic) == 0 {
			continue
		}
		where = append(where, fmt.Sprintf("json_extract(topics, '$[%d]') = json(?)", i))
		args = append(args, string(topic))
	}
	if f.FromLedger > 0 {
		where = append(where, "ledger >= "+arg(f.FromLedger))
	}
	if f.ToLedger > 0 {
		where = append(where, "ledger <= "+arg(f.ToLedger))
	}
	if !f.FromTime.IsZero() {
		where = append(where, "created_at >= "+arg(formatTime(f.FromTime)))
	}
	if !f.ToTime.IsZero() {
		where = append(where, "created_at <= "+arg(formatTime(f.ToTime)))
	}

	var groupCol, bucketCol string
	switch bucket {
	case "ledger":
		groupCol = "ledger"
		bucketCol = "ledger"
	default:
		dur, err := time.ParseDuration(bucket)
		if err != nil {
			return nil, fmt.Errorf("invalid bucket %q: %w", bucket, err)
		}
		if dur <= 0 {
			return nil, fmt.Errorf("bucket duration must be positive")
		}
		groupCol = "strftime('%Y-%m-%dT%H:%M:%S', datetime(created_at, 'unixepoch'))"
		bucketCol = groupCol
	}

	query := "SELECT " + bucketCol + " AS bucket, count(*) AS count FROM events"
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	query += " GROUP BY " + groupCol + " ORDER BY " + groupCol

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("aggregating events: %w", err)
	}
	defer rows.Close()

	var buckets []AggregateBucket
	for rows.Next() {
		var b AggregateBucket
		if err := rows.Scan(&b.Bucket, &b.Count); err != nil {
			return nil, err
		}
		buckets = append(buckets, b)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading aggregation: %w", err)
	}
	return buckets, nil
}

func (s *SQLite) CountEvents(ctx context.Context, f EventFilter) (int64, error) {
	f.Cursor = ""
	f.Order = ""
	f.OrderBy = ""
	f.Limit = 0

	var (
		where []string
		args  []any
	)
	arg := func(v any) string {
		args = append(args, v)
		return "?"
	}
	if f.ContractID != "" {
		where = append(where, "contract_id = "+arg(f.ContractID))
	}
	if len(f.Types) > 0 {
		where = append(where, sqliteTypeIn("type", f.Types, arg))
	}
	if len(f.Topic) > 0 {
		where = append(where, topicContainsExpr(arg(f.Topic)))
	}
	if len(f.TopicContains) > 0 {
		tc := f.TopicContains
		var arr []json.RawMessage
		if json.Unmarshal(tc, &arr) == nil {
			for _, elem := range arr {
				where = append(where, topicContainsExpr(arg(elem)))
			}
		} else {
			where = append(where, "1=0")
		}
	}
	for i, topic := range []json.RawMessage{f.Topic0, f.Topic1, f.Topic2, f.Topic3} {
		if len(topic) == 0 {
			continue
		}
		where = append(where, fmt.Sprintf("json_extract(topics, '$[%d]') = json(?)", i))
		args = append(args, string(topic))
	}
	if f.FromLedger > 0 {
		where = append(where, "ledger >= "+arg(f.FromLedger))
	}
	if f.ToLedger > 0 {
		where = append(where, "ledger <= "+arg(f.ToLedger))
	}
	if !f.FromTime.IsZero() {
		where = append(where, "created_at >= "+arg(formatTime(f.FromTime)))
	}
	if !f.ToTime.IsZero() {
		where = append(where, "created_at <= "+arg(formatTime(f.ToTime)))
	}

	query := "SELECT count(*) FROM events"
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}

	var total int64
	err := s.db.QueryRowContext(ctx, query, args...).Scan(&total)
	if err != nil {
		return 0, fmt.Errorf("counting events: %w", err)
	}
	return total, nil
}

func (s *SQLite) QueryAddressEvents(ctx context.Context, address string, f EventFilter) ([]Event, string, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = DefaultQueryLimit
	}
	if limit > MaxQueryLimit {
		limit = MaxQueryLimit
	}

	var (
		where []string
		args  []any
	)
	arg := func(v any) string {
		args = append(args, v)
		return "?"
	}

	// Join with event_addresses to find events for this address.
	where = append(where, "ea.address = "+arg(address))
	where = append(where, "e.id = ea.event_id")

	if f.ContractID != "" {
		where = append(where, "e.contract_id = "+arg(f.ContractID))
	}
	if len(f.Types) > 0 {
		where = append(where, sqliteTypeIn("e.type", f.Types, arg))
	}
	if f.FromLedger > 0 {
		where = append(where, "e.ledger >= "+arg(f.FromLedger))
	}
	if f.ToLedger > 0 {
		where = append(where, "e.ledger <= "+arg(f.ToLedger))
	}

	// Cursor: event_id-based pagination (paging by event ID in chronological order).
	orderDir := "ASC"
	cursorOp := ">"
	if f.Order == "desc" {
		orderDir = "DESC"
		cursorOp = "<"
	}
	orderCols := "e.id " + orderDir

	if f.Cursor != "" {
		cursorID, err := DecodeEventIDCursorForBackend(CursorBackendSQLite, f.Cursor)
		if err != nil {
			return nil, "", err
		}
		where = append(where, "e.id "+cursorOp+" "+arg(cursorID))
	}

	query := `SELECT ` + eventColumnsSQLite + `
		FROM events e
		INNER JOIN event_addresses ea ON ea.event_id = e.id`
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	query += " ORDER BY " + orderCols + " LIMIT " + arg(limit+1)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, "", fmt.Errorf("querying address events for %s: %w", address, err)
	}
	defer rows.Close()

	events := make([]Event, 0, limit)
	for rows.Next() {
		e, err := scanEventSQLite(rows)
		if err != nil {
			return nil, "", err
		}
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("reading address events: %w", err)
	}

	next := ""
	if len(events) > limit {
		events = events[:limit]
		next = events[limit-1].ID
	}
	return events, next, nil
}

func (s *SQLite) CountAddressEvents(ctx context.Context, address string) (int64, error) {
	var total int64
	err := s.db.QueryRowContext(ctx, `
		SELECT count(*) FROM events e
		INNER JOIN event_addresses ea ON ea.event_id = e.id
		WHERE ea.address = ?`, address,
	).Scan(&total)
	if err != nil {
		return 0, fmt.Errorf("counting address events for %s: %w", address, err)
	}
	return total, nil
}

func (s *SQLite) CountContracts(ctx context.Context, f ContractsFilter) (int64, error) {
	var (
		where []string
		args  []any
	)
	arg := func(v any) string {
		args = append(args, v)
		return "?"
	}
	if f.ContractIDPrefix != "" {
		where = append(where, "contract_id LIKE "+arg(f.ContractIDPrefix+"%"))
	}
	query := "SELECT count(*) FROM (SELECT contract_id FROM events"
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	query += " GROUP BY contract_id) AS sub"

	var total int64
	err := s.db.QueryRowContext(ctx, query, args...).Scan(&total)
	if err != nil {
		return 0, fmt.Errorf("counting contracts: %w", err)
	}
	return total, nil
}

func (s *SQLite) DeadLetterEvent(ctx context.Context, in DeadLetterInput) (DeadLetter, error) {
	errStr := ""
	if in.Err != nil {
		errStr = in.Err.Error()
	}
	var d DeadLetter
	err := s.db.QueryRowContext(ctx, `
		INSERT INTO dead_letters
		    (event_id, contract_id, ledger, type, tx_hash,
		     topic_xdr, value_xdr, error, attempts, last_attempt)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, datetime('now'))
		ON CONFLICT (event_id) DO UPDATE SET
		    error        = excluded.error,
		    attempts     = dead_letters.attempts + 1,
		    last_attempt = datetime('now'),
		    topic_xdr    = excluded.topic_xdr,
		    value_xdr    = excluded.value_xdr
		RETURNING id, event_id, contract_id, ledger, type, tx_hash,
		          topic_xdr, value_xdr, error, attempts, last_attempt, created_at`,
		in.EventID, in.ContractID, in.Ledger, in.Type, in.TxHash,
		in.TopicXDR, in.ValueXDR, errStr,
	).Scan(&d.ID, &d.EventID, &d.ContractID, &d.Ledger, &d.Type, &d.TxHash,
		&d.TopicXDR, &d.ValueXDR, &d.Error, &d.Attempts, &d.LastAttempt, &d.CreatedAt)
	if err != nil {
		return DeadLetter{}, fmt.Errorf("recording dead letter: %w", err)
	}
	return d, nil
}

func (s *SQLite) ListDeadLetters(ctx context.Context, contractID string, limit int, cursor string) ([]DeadLetter, string, error) {
	if limit <= 0 {
		limit = DefaultQueryLimit
	}
	if limit > MaxQueryLimit {
		limit = MaxQueryLimit
	}
	var (
		where []string
		args  []any
	)
	arg := func(v any) string {
		args = append(args, v)
		return "?"
	}
	if contractID != "" {
		where = append(where, "contract_id = "+arg(contractID))
	}
	if cursor != "" {
		afterID, err := DecodeDeadLetterCursorForBackend(CursorBackendSQLite, cursor)
		if err != nil {
			return nil, "", err
		}
		where = append(where, "dead_letters.id < "+arg(strconv.FormatInt(afterID, 10)))
	}
	query := "SELECT id, event_id, contract_id, ledger, type, tx_hash, topic_xdr, value_xdr, error, attempts, last_attempt, created_at FROM dead_letters"
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	query += " ORDER BY id DESC LIMIT " + arg(limit+1)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, "", fmt.Errorf("listing dead letters: %w", err)
	}
	defer rows.Close()

	var letters []DeadLetter
	for rows.Next() {
		var d DeadLetter
		var txHash, valueXDR *string
		if err := rows.Scan(&d.ID, &d.EventID, &d.ContractID, &d.Ledger, &d.Type, &txHash,
			&d.TopicXDR, &valueXDR, &d.Error, &d.Attempts, &d.LastAttempt, &d.CreatedAt); err != nil {
			return nil, "", err
		}
		if txHash != nil {
			d.TxHash = *txHash
		}
		if valueXDR != nil {
			d.ValueXDR = *valueXDR
		}
		letters = append(letters, d)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("reading dead letters: %w", err)
	}
	next := ""
	if len(letters) > limit {
		letters = letters[:limit]
		next = EncodeDeadLetterCursorForBackend(CursorBackendSQLite, letters[limit-1].ID)
	}
	return letters, next, nil
}

// CountDeadLetters returns the total number of dead-letter rows matching
// the same contract filter as ListDeadLetters ("" means all contracts).
// Pagination is ignored: the count is the full match set behind any page.
func (s *SQLite) CountDeadLetters(ctx context.Context, contractID string) (int64, error) {
	var total int64
	var err error
	if contractID != "" {
		err = s.db.QueryRowContext(ctx,
			`SELECT count(*) FROM dead_letters WHERE contract_id = ?`,
			contractID,
		).Scan(&total)
	} else {
		err = s.db.QueryRowContext(ctx, `SELECT count(*) FROM dead_letters`).Scan(&total)
	}
	if err != nil {
		return 0, fmt.Errorf("counting dead letters: %w", err)
	}
	return total, nil
}

func (s *SQLite) GetDeadLetter(ctx context.Context, id int64) (DeadLetter, error) {
	var d DeadLetter
	var txHash, valueXDR *string
	err := s.db.QueryRowContext(ctx, `
		SELECT id, event_id, contract_id, ledger, type, tx_hash,
		       topic_xdr, value_xdr, error, attempts, last_attempt, created_at
		FROM dead_letters WHERE id = ?`, id,
	).Scan(&d.ID, &d.EventID, &d.ContractID, &d.Ledger, &d.Type, &txHash,
		&d.TopicXDR, &valueXDR, &d.Error, &d.Attempts, &d.LastAttempt, &d.CreatedAt)
	if err == sql.ErrNoRows {
		return DeadLetter{}, ErrNotFound
	}
	if err != nil {
		return DeadLetter{}, fmt.Errorf("getting dead letter: %w", err)
	}
	if txHash != nil {
		d.TxHash = *txHash
	}
	if valueXDR != nil {
		d.ValueXDR = *valueXDR
	}
	return d, nil
}

func (s *SQLite) DeleteDeadLetter(ctx context.Context, id int64) error {
	res, err := s.db.ExecContext(ctx, "DELETE FROM dead_letters WHERE id = ?", id)
	if err != nil {
		return fmt.Errorf("deleting dead letter: %w", err)
	}
	if n, err := res.RowsAffected(); err == nil && n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *SQLite) DeleteEventsBefore(ctx context.Context, maxLedger int64, beforeTime time.Time, limit int) (int64, error) {
	if limit <= 0 {
		return 0, nil
	}
	var (
		where string
		args  []any
	)
	arg := func(v any) string {
		args = append(args, v)
		return "?"
	}
	where = "ledger < " + arg(maxLedger)
	if !beforeTime.IsZero() {
		where += " AND created_at < " + arg(beforeTime)
	}
	q := fmt.Sprintf("DELETE FROM events WHERE id IN (SELECT id FROM events WHERE %s LIMIT %d)", where, limit)
	result, err := s.db.ExecContext(ctx, q, args...)
	if err != nil {
		return 0, fmt.Errorf("deleting events before ledger %d: %w", maxLedger, err)
	}
	rows, _ := result.RowsAffected()
	return rows, nil
}

func (s *SQLite) DeleteEventsBeforeLedger(ctx context.Context, beforeLedger int64) (int64, error) {
	result, err := s.db.ExecContext(ctx, "DELETE FROM events WHERE ledger < ?", beforeLedger)
	if err != nil {
		return 0, fmt.Errorf("deleting events before ledger %d: %w", beforeLedger, err)
	}
	rows, _ := result.RowsAffected()
	return rows, nil
}
func (s *SQLite) CountEventsBefore(ctx context.Context, maxLedger int64, beforeTime time.Time, limit int) (int64, error) {
	var where string
	var args []interface{}
	where = "ledger < ?"
	args = append(args, maxLedger)
	if !beforeTime.IsZero() {
		where += " AND created_at < ?"
		args = append(args, beforeTime)
	}
	var total int64
	query := "SELECT count(*) FROM (SELECT 1 FROM events WHERE " + where + " LIMIT " + fmt.Sprintf("%d", limit) + ")"
	err := s.db.QueryRowContext(ctx, query, args...).Scan(&total)
	if err != nil {
		return 0, fmt.Errorf("counting events before ledger %d: %w", maxLedger, err)
	}
	return total, nil
}

func (s *SQLite) GetAddressSummary(ctx context.Context, address string) (AddressSummary, error) {
	// An address with no events still yields one aggregate row, holding
	// NULLs, so every column is scanned through a nullable type.
	var (
		first, last sql.NullInt64
		count       int64
		contracts   sql.NullString
	)
	err := s.db.QueryRowContext(ctx, `
		SELECT
			min(e.ledger),
			max(e.ledger),
			count(*),
			group_concat(DISTINCT e.contract_id)
		FROM events e
		INNER JOIN event_addresses ea ON ea.event_id = e.id
		WHERE ea.address = ?`, address,
	).Scan(&first, &last, &count, &contracts)
	if err != nil {
		return AddressSummary{}, fmt.Errorf("loading address summary for %s: %w", address, err)
	}
	if count == 0 {
		return AddressSummary{Address: address}, ErrNotFound
	}
	ids := strings.Split(contracts.String, ",")
	sort.Strings(ids)
	return AddressSummary{
		Address:           address,
		FirstSeenLedger:   first.Int64,
		LastSeenLedger:    last.Int64,
		EventCount:        count,
		DistinctContracts: ids,
	}, nil
}

func (s *SQLite) LedgerRangeCensus(ctx context.Context, fromLedger, toLedger int64, idsOnly bool) ([]LedgerCensus, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT ledger, count(*) AS count, group_concat(id ORDER BY id)
		FROM events
		WHERE ledger >= ? AND ledger <= ?
		GROUP BY ledger
		ORDER BY ledger`,
		fromLedger, toLedger,
	)
	if err != nil {
		return nil, fmt.Errorf("ledger range census [%d,%d]: %w", fromLedger, toLedger, err)
	}
	defer rows.Close()

	var out []LedgerCensus
	for rows.Next() {
		var (
			c     LedgerCensus
			ids   sql.NullString
			count int
		)
		if err := rows.Scan(&c.Ledger, &count, &ids); err != nil {
			return nil, err
		}
		c.Count = count
		if idsOnly && ids.Valid && ids.String != "" {
			c.IDs = strings.Split(ids.String, ",")
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *SQLite) GetIngestionState(ctx context.Context) (IngestionState, error) {
	return s.GetIngestionStateForNetwork(ctx, "default")
}

func (s *SQLite) GetIngestionStateForNetwork(ctx context.Context, network string) (IngestionState, error) {
	var st IngestionState
	var ts string
	var poll *string
	err := s.db.QueryRowContext(ctx,
		`SELECT network, last_ingested_ledger, last_cursor, last_successful_poll, updated_at FROM ingestion_state WHERE network = ?`, defaultNetwork(network),
	).Scan(&st.Network, &st.LastIngestedLedger, &st.LastCursor, &poll, &ts)
	if errors.Is(err, sql.ErrNoRows) {
		return IngestionState{}, ErrNotFound
	}
	if err != nil {
		return IngestionState{}, fmt.Errorf("loading ingestion state: %w", err)
	}
	st.UpdatedAt = parseTime(ts)
	if poll != nil {
		parsed := parseTime(*poll)
		st.LastSuccessfulPoll = &parsed
	}
	return st, nil
}

func (s *SQLite) SaveIngestionState(ctx context.Context, st IngestionState) error {
	st.Network = defaultNetwork(st.Network)
	now := formatTime(time.Now().UTC())
	// last_successful_poll mirrors the Postgres backend: the UPSERT sets
	// it to EXCLUDED.last_successful_poll, so a nil value overwrites with
	// NULL (not the previous timestamp). A non-nil poll is stored as an
	// sqliteTimeLayout string that parseTime round-trips on read.
	var poll any
	if st.LastSuccessfulPoll != nil {
		poll = formatTime(*st.LastSuccessfulPoll)
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO ingestion_state (network, last_ingested_ledger, last_cursor, last_successful_poll, updated_at)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (network) DO UPDATE SET
			last_ingested_ledger = excluded.last_ingested_ledger,
			last_cursor          = excluded.last_cursor,
			last_successful_poll = excluded.last_successful_poll,
			updated_at           = excluded.updated_at`,
		st.Network, st.LastIngestedLedger, st.LastCursor, poll, now,
	)
	if err != nil {
		return fmt.Errorf("saving ingestion state: %w", err)
	}
	return nil
}

func (s *SQLite) GetAuditState(ctx context.Context, network string) (AuditState, error) {
	var (
		st AuditState
		ts string
	)
	err := s.db.QueryRowContext(ctx,
		`SELECT network, verified_through_ledger, updated_at FROM audit_state WHERE network = ?`,
		defaultNetwork(network),
	).Scan(&st.Network, &st.VerifiedThroughLedger, &ts)
	if errors.Is(err, sql.ErrNoRows) {
		return AuditState{}, ErrNotFound
	}
	if err != nil {
		return AuditState{}, fmt.Errorf("loading audit state for network %q: %w", network, err)
	}
	st.UpdatedAt = parseTime(ts)
	return st, nil
}

func (s *SQLite) SaveAuditState(ctx context.Context, st AuditState) error {
	now := formatTime(time.Now().UTC())
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO audit_state (network, verified_through_ledger, updated_at)
		VALUES (?, ?, ?)
		ON CONFLICT (network) DO UPDATE SET
			verified_through_ledger = excluded.verified_through_ledger,
			updated_at              = excluded.updated_at`,
		defaultNetwork(st.Network), st.VerifiedThroughLedger, now,
	)
	if err != nil {
		return fmt.Errorf("saving audit state for network %q: %w", st.Network, err)
	}
	return nil
}

func (s *SQLite) SaveAuditStateIfGreater(ctx context.Context, network string, ledger int64) (AuditState, error) {
	now := formatTime(time.Now().UTC())
	network = defaultNetwork(network)

	// First INSERT will succeed when the table has no row for this network.
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO audit_state (network, verified_through_ledger, updated_at)
		VALUES (?, ?, ?)`,
		network, ledger, now)
	if err == nil {
		return AuditState{Network: network, VerifiedThroughLedger: ledger, UpdatedAt: time.Now().UTC()}, nil
	}

	// Row exists — update only when the candidate is greater than the stored value.
	res, err := s.db.ExecContext(ctx, `
		UPDATE audit_state
		SET verified_through_ledger = ?, updated_at = ?
		WHERE network = ? AND ? > verified_through_ledger`,
		ledger, now, network, ledger)
	if err != nil {
		return AuditState{}, fmt.Errorf("saving audit state (if greater): %w", err)
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		return s.GetAuditState(ctx, network)
	}
	// Candidate was not greater — return the current stored state.
	return s.GetAuditState(ctx, network)
}

func (s *SQLite) ListWatchedContracts(ctx context.Context) ([]WatchedContract, error) {
	return s.ListWatchedContractsScoped(ctx, WildcardScope())
}

func (s *SQLite) ListWatchedContractsScoped(ctx context.Context, sc Scope) ([]WatchedContract, error) {
	if sc.DeniesAll() {
		return []WatchedContract{}, nil
	}
	rows, err := s.db.QueryContext(ctx, `SELECT network, contract_id FROM watched_contracts ORDER BY network, contract_id`)
	if err != nil {
		return nil, fmt.Errorf("listing watched contracts: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []WatchedContract
	for rows.Next() {
		var wc WatchedContract
		if err := rows.Scan(&wc.Network, &wc.ContractID); err != nil {
			return nil, err
		}
		if sc.Allows(wc.ContractID) {
			out = append(out, wc)
		}
	}
	return out, rows.Err()
}

func (s *SQLite) AddWatchedContract(ctx context.Context, w WatchedContract) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO watched_contracts (network, contract_id) VALUES (?, ?)
		ON CONFLICT (network, contract_id) DO NOTHING`, defaultNetwork(w.Network), w.ContractID)
	if err != nil {
		return fmt.Errorf("adding watched contract: %w", err)
	}
	return nil
}

func (s *SQLite) RemoveWatchedContract(ctx context.Context, w WatchedContract) error {
	result, err := s.db.ExecContext(ctx,
		`DELETE FROM watched_contracts WHERE network = ? AND contract_id = ?`,
		defaultNetwork(w.Network), w.ContractID)
	if err != nil {
		return fmt.Errorf("removing watched contract: %w", err)
	}
	n, _ := result.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *SQLite) RecordAuditFinding(ctx context.Context, f AuditFinding) (AuditFinding, error) {
	missingIDs := "[]"
	if len(f.MissingIDs) > 0 {
		b, _ := json.Marshal(f.MissingIDs)
		missingIDs = string(b)
	}
	// created_at returns as a driver string, not a time.Time: SQLite's
	// column default is a strftime expression and the driver does not
	// convert it, so the scan goes through the shared parseTime helper
	// exactly like every other read of this column.
	var createdAt string
	err := s.db.QueryRowContext(ctx, `
		INSERT INTO audit_findings
			(network, from_ledger, to_ledger, expected_count, actual_count,
			 missing_ids, status, attempts)
		VALUES (?, ?, ?, ?, ?, ?, ?, 0)
		RETURNING id, created_at`,
		defaultNetwork(f.Network), f.FromLedger, f.ToLedger, f.ExpectedCount, f.ActualCount,
		missingIDs, f.Status,
	).Scan(&f.ID, &createdAt)
	if err != nil {
		return AuditFinding{}, fmt.Errorf("recording audit finding: %w", err)
	}
	f.CreatedAt = parseTime(createdAt)
	return f, nil
}

func (s *SQLite) UpdateAuditFinding(ctx context.Context, f AuditFinding) error {
	var lastAttempted any
	if !f.LastAttemptedAt.IsZero() {
		lastAttempted = formatTime(f.LastAttemptedAt)
	}
	missingIDs := "[]"
	if len(f.MissingIDs) > 0 {
		b, _ := json.Marshal(f.MissingIDs)
		missingIDs = string(b)
	}
	_, err := s.db.ExecContext(ctx, `
		UPDATE audit_findings SET
			status            = ?,
			attempts          = ?,
			last_attempted_at = ?,
			last_error        = ?,
			missing_ids       = ?
		WHERE id = ?`,
		f.Status, f.Attempts, lastAttempted, nullableText(f.LastError), missingIDs, f.ID,
	)
	if err != nil {
		return fmt.Errorf("updating audit finding %d: %w", f.ID, err)
	}
	return nil
}

func (s *SQLite) ListOpenFindingsByRange(ctx context.Context, network string, fromLedger, toLedger int64) (AuditFinding, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, network, from_ledger, to_ledger, expected_count, actual_count,
		       missing_ids, status, attempts, last_attempted_at, last_error, created_at
		FROM audit_findings
		WHERE network = ?
		  AND status IN ('open', 'unrecoverable')
		  AND from_ledger <= ?
		  AND to_ledger   >= ?
		ORDER BY id DESC
		LIMIT 1`,
		defaultNetwork(network), toLedger, fromLedger,
	)
	return scanAuditFinding(row)
}

func scanAuditFinding(row *sql.Row) (AuditFinding, error) {
	var (
		f             AuditFinding
		lastAttempted *string
		lastError     *string
		missingIDs    string
		createdAt     string
	)
	err := row.Scan(&f.ID, &f.Network, &f.FromLedger, &f.ToLedger, &f.ExpectedCount, &f.ActualCount,
		&missingIDs, &f.Status, &f.Attempts, &lastAttempted, &lastError, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return AuditFinding{}, ErrNotFound
	}
	if err != nil {
		return AuditFinding{}, fmt.Errorf("listing findings: %w", err)
	}
	if lastAttempted != nil {
		f.LastAttemptedAt = parseTime(*lastAttempted)
	}
	if lastError != nil {
		f.LastError = *lastError
	}
	_ = json.Unmarshal([]byte(missingIDs), &f.MissingIDs)
	f.CreatedAt = parseTime(createdAt)
	return f, nil
}

func (s *SQLite) CreateSubscription(ctx context.Context, sub Subscription) (Subscription, error) {
	filtersJSON, err := json.Marshal(sub.Filters)
	if err != nil {
		return Subscription{}, fmt.Errorf("marshaling subscription filters: %w", err)
	}
	storedSecret, err := encryptSubscriptionSecret(s.FieldEncryptor(), sub.Secret)
	if err != nil {
		return Subscription{}, fmt.Errorf("encrypting subscription secret: %w", err)
	}
	var createdAt string
	err = s.db.QueryRowContext(ctx, `
		INSERT INTO subscriptions (url, filters, secret, enabled)
		VALUES (?, ?, ?, ?)
		RETURNING id, failure_count, created_at`,
		sub.URL, string(filtersJSON), storedSecret, sub.Enabled,
	).Scan(&sub.ID, &sub.FailureCount, &createdAt)
	if err != nil {
		return Subscription{}, fmt.Errorf("creating subscription: %w", err)
	}
	sub.CreatedAt = parseTime(createdAt)
	return sub, nil
}

func (s *SQLite) GetSubscription(ctx context.Context, id int64, _ SubscriptionOwner) (Subscription, error) {
	return scanSubscription(s.db.QueryRowContext(ctx, `
		SELECT id, url, filters, secret, enabled, failure_count, created_at
		FROM subscriptions WHERE id = ?`, id), s.FieldEncryptor())
}

func (s *SQLite) ListSubscriptions(ctx context.Context, _ SubscriptionOwner) ([]Subscription, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, url, filters, secret, enabled, failure_count, created_at
		FROM subscriptions ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("listing subscriptions: %w", err)
	}
	defer rows.Close()
	return scanSubscriptionsSQLite(rows, s.FieldEncryptor())
}

func (s *SQLite) UpdateSubscription(ctx context.Context, sub Subscription, _ SubscriptionOwner) (Subscription, error) {
	filtersJSON, err := json.Marshal(sub.Filters)
	if err != nil {
		return Subscription{}, fmt.Errorf("marshaling subscription filters: %w", err)
	}
	storedSecret, err := encryptSubscriptionSecret(s.FieldEncryptor(), sub.Secret)
	if err != nil {
		return Subscription{}, fmt.Errorf("encrypting subscription %d secret: %w", sub.ID, err)
	}
	_, err = s.db.ExecContext(ctx, `
		UPDATE subscriptions SET
			url    = ?,
			filters = ?,
			secret  = ?,
			enabled = ?
		WHERE id = ?`,
		sub.URL, string(filtersJSON), storedSecret, sub.Enabled, sub.ID,
	)
	if err != nil {
		return Subscription{}, fmt.Errorf("updating subscription %d: %w", sub.ID, err)
	}
	return s.GetSubscription(ctx, sub.ID, SubscriptionOwner{})
}

func (s *SQLite) DeleteSubscription(ctx context.Context, id int64, _ SubscriptionOwner) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM subscriptions WHERE id = ?`, id)
	if err != nil {
		return fmt.Errorf("deleting subscription %d: %w", id, err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *SQLite) ListEnabledSubscriptions(ctx context.Context) ([]Subscription, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, url, filters, secret, enabled, failure_count, created_at
		FROM subscriptions WHERE enabled = 1 ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("listing enabled subscriptions: %w", err)
	}
	defer rows.Close()
	return scanSubscriptionsSQLite(rows, s.FieldEncryptor())
}

func (s *SQLite) IncrementSubscriptionFailures(ctx context.Context, id int64, maxFailures int) (int, bool, error) {
	var newCount int
	var enabled bool
	err := s.db.QueryRowContext(ctx, `
		UPDATE subscriptions SET
			failure_count = failure_count + 1,
			enabled = CASE WHEN failure_count + 1 >= ? THEN 0 ELSE enabled END
		WHERE id = ?
		RETURNING failure_count, enabled`,
		maxFailures, id,
	).Scan(&newCount, &enabled)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, ErrNotFound
	}
	if err != nil {
		return 0, false, fmt.Errorf("incrementing failures for subscription %d: %w", id, err)
	}
	return newCount, !enabled, nil
}

func (s *SQLite) ResetSubscriptionFailures(ctx context.Context, id int64) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE subscriptions SET failure_count = 0 WHERE id = ?`, id)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("resetting failures for subscription %d: %w", id, err)
	}
	return nil
}

func (s *SQLite) RecordDeliveryAttempt(ctx context.Context, a DeliveryAttempt) (DeliveryAttempt, error) {
	err := s.db.QueryRowContext(ctx, `
		INSERT INTO delivery_attempts
			(subscription_id, event_id, status, response_code, duration_ms, error)
		VALUES (?, ?, ?, ?, ?, ?)
		RETURNING id, created_at`,
		a.SubscriptionID, a.EventID, a.Status, a.ResponseCode,
		a.DurationMs, a.Error, // NOT NULL DEFAULT ''; empty means success, never NULL
	).Scan(&a.ID, &a.CreatedAt)
	if err != nil {
		return DeliveryAttempt{}, fmt.Errorf("recording delivery attempt: %w", err)
	}
	return a, nil
}

func (s *SQLite) ListDeliveryAttempts(ctx context.Context, subscriptionID int64, limit int, _ SubscriptionOwner) ([]DeliveryAttempt, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, subscription_id, event_id, status, response_code,
		       duration_ms, error, created_at
		FROM delivery_attempts
		WHERE subscription_id = ?
		ORDER BY created_at DESC
		LIMIT ?`,
		subscriptionID, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("listing delivery attempts: %w", err)
	}
	defer rows.Close()

	var attempts []DeliveryAttempt
	for rows.Next() {
		var (
			a         DeliveryAttempt
			errStr    *string
			createdAt string
		)
		if err := rows.Scan(&a.ID, &a.SubscriptionID, &a.EventID, &a.Status,
			&a.ResponseCode, &a.DurationMs, &errStr, &createdAt); err != nil {
			return nil, fmt.Errorf("scanning delivery attempt: %w", err)
		}
		if errStr != nil {
			a.Error = *errStr
		}
		a.CreatedAt = parseTime(createdAt)
		attempts = append(attempts, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading delivery attempts: %w", err)
	}
	return attempts, nil
}

// CountDeliveryAttempts returns the total number of delivery attempts
// recorded for a subscription, ignoring the list's limit. SQLite applies
// no owner filter (mirroring ListDeliveryAttempts) — the multi-tenant
// owner boundary lives in Postgres.
func (s *SQLite) CountDeliveryAttempts(ctx context.Context, subscriptionID int64, _ SubscriptionOwner) (int64, error) {
	var total int64
	err := s.db.QueryRowContext(ctx,
		`SELECT count(*) FROM delivery_attempts WHERE subscription_id = ?`,
		subscriptionID,
	).Scan(&total)
	if err != nil {
		return 0, fmt.Errorf("counting delivery attempts: %w", err)
	}
	return total, nil
}

func (s *SQLite) GetContractSpec(ctx context.Context, wasmHash string) ([]byte, error) {
	var specJSON string
	err := s.db.QueryRowContext(ctx,
		`SELECT spec_json FROM contract_specs WHERE wasm_hash = ?`, wasmHash,
	).Scan(&specJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("loading contract spec for wasm_hash %s: %w", wasmHash, err)
	}
	return []byte(specJSON), nil
}

func (s *SQLite) SetContractSpec(ctx context.Context, wasmHash, contractID string, specJSON []byte) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO contract_specs (wasm_hash, contract_id, spec_json, fetched_at)
		VALUES (?, ?, ?, datetime('now'))
		ON CONFLICT (wasm_hash) DO UPDATE SET
			spec_json  = excluded.spec_json,
			fetched_at = excluded.fetched_at`,
		wasmHash, contractID, string(specJSON),
	)
	if err != nil {
		return fmt.Errorf("saving contract spec for %s: %w", wasmHash, err)
	}
	return nil
}

func (s *SQLite) GetContractSpecOverride(ctx context.Context, contractID string) ([]byte, error) {
	var specJSON string
	err := s.db.QueryRowContext(ctx,
		`SELECT spec_json FROM contract_spec_overrides WHERE contract_id = ?`, contractID,
	).Scan(&specJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("loading contract spec override for %s: %w", contractID, err)
	}
	return []byte(specJSON), nil
}

func (s *SQLite) SetContractSpecOverride(ctx context.Context, contractID string, specJSON []byte) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO contract_spec_overrides (contract_id, spec_json, updated_at)
		VALUES (?, ?, datetime('now'))
		ON CONFLICT (contract_id) DO UPDATE SET
			spec_json  = excluded.spec_json,
			updated_at = excluded.updated_at`,
		contractID, string(specJSON),
	)
	if err != nil {
		return fmt.Errorf("saving contract spec override for %s: %w", contractID, err)
	}
	return nil
}

func (s *SQLite) DeleteContractSpecOverride(ctx context.Context, contractID string) error {
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM contract_spec_overrides WHERE contract_id = ?`, contractID,
	)
	if err != nil {
		return fmt.Errorf("deleting contract spec override for %s: %w", contractID, err)
	}
	return nil
}

// SetContractSpecOverrideWithHistory upserts the override and appends the
// history row in one transaction, so the recorded history can never disagree
// with the stored override.
func (s *SQLite) SetContractSpecOverrideWithHistory(ctx context.Context, contractID string, specJSON []byte, apiKeyPrefix string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("starting contract spec override transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO contract_spec_overrides (contract_id, spec_json, updated_at)
		VALUES (?, ?, datetime('now'))
		ON CONFLICT (contract_id) DO UPDATE SET
			spec_json  = excluded.spec_json,
			updated_at = datetime('now')`,
		contractID, string(specJSON),
	); err != nil {
		return fmt.Errorf("saving contract spec override for %s: %w", contractID, err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO contract_spec_override_history (contract_id, spec_json, api_key_prefix)
		VALUES (?, ?, ?)`,
		contractID, string(specJSON), apiKeyPrefix,
	); err != nil {
		return fmt.Errorf("recording contract spec override history for %s: %w", contractID, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("committing contract spec override for %s: %w", contractID, err)
	}
	return nil
}

// DeleteContractSpecOverrideWithHistory removes the override and appends a
// tombstone history row in one transaction.
func (s *SQLite) DeleteContractSpecOverrideWithHistory(ctx context.Context, contractID string, apiKeyPrefix string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("starting contract spec override transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx,
		`DELETE FROM contract_spec_overrides WHERE contract_id = ?`, contractID,
	); err != nil {
		return fmt.Errorf("deleting contract spec override for %s: %w", contractID, err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO contract_spec_override_history (contract_id, spec_json, api_key_prefix)
		VALUES (?, NULL, ?)`,
		contractID, apiKeyPrefix,
	); err != nil {
		return fmt.Errorf("recording contract spec override history for %s: %w", contractID, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("committing contract spec override delete for %s: %w", contractID, err)
	}
	return nil
}

// ListContractSpecOverrideHistory returns a contract's override history
// newest first, with cursor pagination over the version id.
func (s *SQLite) ListContractSpecOverrideHistory(ctx context.Context, contractID string, limit int, cursor string) ([]ContractSpecOverrideVersion, string, error) {
	if limit <= 0 {
		limit = DefaultQueryLimit
	}

	var afterID int64
	if cursor != "" {
		id, err := DecodeSpecOverrideHistoryCursorForBackend(CursorBackendSQLite, cursor)
		if err != nil {
			return nil, "", err
		}
		afterID = id
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT id, contract_id, spec_json, api_key_prefix, created_at
		FROM contract_spec_override_history
		WHERE contract_id = ? AND (? = 0 OR id < ?)
		ORDER BY id DESC
		LIMIT ?`,
		contractID, afterID, afterID, limit,
	)
	if err != nil {
		return nil, "", fmt.Errorf("listing contract spec override history for %s: %w", contractID, err)
	}
	defer rows.Close()

	var out []ContractSpecOverrideVersion
	for rows.Next() {
		var (
			v       ContractSpecOverrideVersion
			specSQL sql.NullString
			ts      string
		)
		if err := rows.Scan(&v.ID, &v.ContractID, &specSQL, &v.APIKeyPrefix, &ts); err != nil {
			return nil, "", fmt.Errorf("scanning contract spec override history for %s: %w", contractID, err)
		}
		// A tombstone row stores NULL, so the spec is absent rather than empty.
		if specSQL.Valid && specSQL.String != "" {
			v.Spec = []byte(specSQL.String)
		}
		v.CreatedAt = parseTime(ts)
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("listing contract spec override history for %s: %w", contractID, err)
	}

	next := ""
	if len(out) == limit {
		next = EncodeSpecOverrideHistoryCursorForBackend(CursorBackendSQLite, out[len(out)-1].ID)
	}
	return out, next, nil
}

func (s *SQLite) Stats(ctx context.Context, _ Scope) (Stats, error) {
	var st Stats
	err := s.db.QueryRowContext(ctx, `
		SELECT
			(SELECT count(*) FROM events),
			(SELECT coalesce(max(last_ingested_ledger), 0) FROM ingestion_state),
			(SELECT coalesce(max(verified_through_ledger), 0) FROM audit_state),
			(SELECT coalesce(min(ledger), 0) FROM events),
			(SELECT count(DISTINCT contract_id) FROM events),
			(SELECT count(*) FROM watched_contracts)`,
	).Scan(&st.TotalEvents, &st.LastIngestedLedger, &st.VerifiedThroughLedger,
		&st.OldestStoredLedger, &st.ContractCount, &st.WatchedContracts)
	if err != nil {
		return Stats{}, fmt.Errorf("loading stats: %w", err)
	}
	return st, nil
}

func (s *SQLite) MigrationVersion(ctx context.Context) (version int, dirty bool, err error) {
	err = s.db.QueryRowContext(ctx,
		`SELECT version, dirty FROM schema_migrations`,
	).Scan(&version, &dirty)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("reading migration version: %w", err)
	}
	return version, dirty, nil
}

func (s *SQLite) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

// --- helpers ---

func scanEventSQLite(row interface {
	Scan(dest ...any) error
}) (Event, error) {
	var (
		e         Event
		createdAt string
		rawTopics *string
		rawValue  sql.NullString
	)
	err := row.Scan(&e.Network, &e.ID, &e.ContractID, &e.Ledger, &e.Type, &e.TxHash,
		&e.TxIndex, &e.OpIndex, &e.InSuccessfulCall, &e.Topics, &e.Value,
		&createdAt, &rawTopics, &rawValue)
	if err != nil {
		return Event{}, err
	}
	e.CreatedAt = parseTime(createdAt)
	if rawTopics != nil {
		_ = json.Unmarshal([]byte(*rawTopics), &e.RawTopicXDR)
	}
	if rawValue.Valid {
		e.RawValueXDR = rawValue.String
	}
	return e, nil
}

func scanSubscription(row interface {
	Scan(dest ...any) error
}, enc *FieldEncryptor) (Subscription, error) {
	var (
		s            Subscription
		filters      string
		storedSecret string
		createdAt    string
	)
	err := row.Scan(&s.ID, &s.URL, &filters, &storedSecret, &s.Enabled,
		&s.FailureCount, &createdAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Subscription{}, ErrNotFound
		}
		return Subscription{}, fmt.Errorf("scanning subscription: %w", err)
	}
	secret, err := decryptSubscriptionSecret(enc, storedSecret)
	if err != nil {
		return Subscription{}, fmt.Errorf("decrypting subscription %d secret: %w", s.ID, err)
	}
	s.Secret = secret
	if filters != "" {
		if err := json.Unmarshal([]byte(filters), &s.Filters); err != nil {
			return Subscription{}, fmt.Errorf("unmarshaling subscription filters: %w", err)
		}
	}
	s.CreatedAt = parseTime(createdAt)
	return s, nil
}

func scanSubscriptionsSQLite(rows *sql.Rows, enc *FieldEncryptor) ([]Subscription, error) {
	var subs []Subscription
	for rows.Next() {
		var (
			s            Subscription
			filters      string
			storedSecret string
			createdAt    string
		)
		if err := rows.Scan(&s.ID, &s.URL, &filters, &storedSecret, &s.Enabled,
			&s.FailureCount, &createdAt); err != nil {
			return nil, fmt.Errorf("scanning subscription: %w", err)
		}
		secret, err := decryptSubscriptionSecret(enc, storedSecret)
		if err != nil {
			return nil, fmt.Errorf("decrypting subscription %d secret: %w", s.ID, err)
		}
		s.Secret = secret
		if filters != "" {
			if err := json.Unmarshal([]byte(filters), &s.Filters); err != nil {
				return nil, fmt.Errorf("unmarshaling subscription filters: %w", err)
			}
		}
		s.CreatedAt = parseTime(createdAt)
		subs = append(subs, s)
	}
	return subs, rows.Err()
}

// sqliteTimeLayout is RFC3339 with a fixed nine-digit fraction. SQLite has
// no timestamp type, so ORDER BY and range filters on these columns compare
// the stored strings byte by byte. time.RFC3339Nano trims trailing zeros,
// which makes "…:00Z" sort after "…:00.5Z"; padding every value to the same
// width keeps string order identical to chronological order. parseTime still
// reads it through its RFC3339Nano branch.
const sqliteTimeLayout = "2006-01-02T15:04:05.000000000Z07:00"

// formatTime renders t in UTC with sqliteTimeLayout. The zero time maps to
// "" so optional columns and filters read as unset rather than year 1.
func formatTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(sqliteTimeLayout)
}

func parseTime(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t, err = time.Parse("2006-01-02 15:04:05", s)
		if err != nil {
			t, err = time.Parse("2006-01-02 15:04:05.999999", s)
			if err != nil {
				return time.Time{}
			}
		}
	}
	return t.UTC()
}

func nullableXDRTopics(s []string) any {
	if len(s) == 0 {
		return nil
	}
	b, _ := json.Marshal(s)
	return string(b)
}

// Contract metadata (token enrichment) is Postgres-only. The SQLite backend
// refuses these operations explicitly rather than reporting empty results:
// a silent zero here would make token enrichment and the per-contract event
// count read as "nothing to do" instead of "this backend cannot answer",
// which is the bug the conformance suite exists to catch.
func (s *SQLite) ListContractIDs(context.Context) ([]string, error) {
	return nil, errUnsupported("sqlite", "ListContractIDs")
}
func (s *SQLite) GetContractMeta(context.Context, string) (ContractMeta, error) {
	return ContractMeta{}, errUnsupported("sqlite", "GetContractMeta")
}
func (s *SQLite) UpsertContractMeta(context.Context, ContractMeta) error {
	return errUnsupported("sqlite", "UpsertContractMeta")
}
func (s *SQLite) CountContractEvents(context.Context, string) (int64, error) {
	return 0, errUnsupported("sqlite", "CountContractEvents")
}
func (s *SQLite) ListContractsNeedingRefresh(context.Context, time.Time) ([]string, error) {
	return nil, errUnsupported("sqlite", "ListContractsNeedingRefresh")
}

// ListContracts returns one ContractSummary per indexed contract, using the
// same aggregate shape and keyset pagination as the Postgres backend. The
// cursor carries (sort value, contract_id); the sort value is normalized to
// the column's stored representation before it is compared, because SQLite
// compares TEXT byte by byte and the RFC3339Nano form contractSortValue
// produces trims trailing zeros while the database stores a fixed-width
// timestamp.
func (s *SQLite) ListContracts(ctx context.Context, f ContractsFilter) ([]ContractSummary, string, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = DefaultQueryLimit
	}
	if limit > MaxQueryLimit {
		limit = MaxQueryLimit
	}
	if !ValidContractsSortKey(f.SortKey) {
		return nil, "", fmt.Errorf("unsupported sort_key %q", f.SortKey)
	}

	sortCol, sortExpr, sortType := contractsSortParts(f.SortKey)
	orderDir := "DESC"
	cursorOp := "<"
	// contract_id is the documented default listing order and reads
	// naturally ascending; activity-style keys keep their historical
	// "busiest first" descending default.
	if strings.EqualFold(f.Order, "asc") ||
		(f.Order == "" && sortCol == "contract_id") {
		orderDir = "ASC"
		cursorOp = ">"
	}
	orderBy := fmt.Sprintf("%s %s, contract_id %s", sortExpr, orderDir, orderDir)
	if sortCol == "contract_id" {
		orderBy = fmt.Sprintf("contract_id %s", orderDir)
	}

	var (
		where []string
		have  []string
		args  []any
	)
	arg := func(v any) string {
		args = append(args, v)
		return "?"
	}
	if f.ContractIDPrefix != "" {
		where = append(where, "contract_id LIKE "+arg(f.ContractIDPrefix+"%"))
	}
	if f.Cursor != "" {
		sortValue, contractID, err := DecodeContractsCursorForBackend(CursorBackendSQLite, f.Cursor)
		if err != nil {
			return nil, "", err
		}
		// Bind the sort value in the type the column stores: integers stay
		// integers so SQLite's type ordering cannot rank TEXT above them,
		// and timestamps use the same fixed-width layout as formatTime.
		normalized, err := contractsCursorValue(sortCol, sortType, sortValue)
		if err != nil {
			return nil, "", err
		}
		if sortCol == "contract_id" {
			where = append(where, "contract_id "+cursorOp+" "+arg(normalized))
		} else {
			// Aggregate sort keys are only addressable after grouping, so
			// the keyset predicate belongs in HAVING rather than WHERE.
			have = append(have,
				fmt.Sprintf("(%s, contract_id) %s (%s, %s)",
					sortCol, cursorOp, arg(normalized), arg(contractID)))
		}
	}

	query := `SELECT contract_id, count(*) AS event_count,
	                 min(ledger) AS first_ledger, max(ledger) AS last_ledger,
	                 max(created_at) AS last_seen
	            FROM events`
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	query += " GROUP BY contract_id"
	if len(have) > 0 {
		query += " HAVING " + strings.Join(have, " AND ")
	}
	query += " ORDER BY " + orderBy + " LIMIT " + arg(limit+1)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, "", fmt.Errorf("listing contracts: %w", err)
	}
	defer rows.Close()

	out := make([]ContractSummary, 0, limit)
	for rows.Next() {
		var (
			c        ContractSummary
			lastSeen string
		)
		if err := rows.Scan(&c.ContractID, &c.EventCount,
			&c.FirstLedger, &c.LastLedger, &lastSeen); err != nil {
			return nil, "", fmt.Errorf("scanning contract summary: %w", err)
		}
		c.LastSeen = parseTime(lastSeen)
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("reading contracts: %w", err)
	}

	next := ""
	if len(out) > limit {
		last := out[limit-1]
		out = out[:limit]
		next = EncodeContractsCursorForBackend(CursorBackendSQLite, f.SortKey, contractSortValue(last, f.SortKey), last.ContractID)
	}
	return out, next, nil
}

// contractsCursorValue converts a decoded cursor's sort half back into the
// value SQLite compares against. A malformed value is client input, so it is
// reported as ErrInvalidContractsCursor rather than a query error.
func contractsCursorValue(sortCol, sortType, value string) (any, error) {
	// count(*) has no declared cast type in contractsSortParts (Postgres
	// compares it as an untyped numeric literal), but SQLite orders TEXT
	// after INTEGER across storage classes, so the count cursor must be
	// bound as an integer or an activity-sorted page would skip rows.
	if sortType == "bigint" || sortCol == "count(*)" {
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%w: contracts cursor", ErrInvalidContractsCursor)
		}
		return n, nil
	}
	switch sortType {
	case "timestamptz":
		t, err := time.Parse(time.RFC3339Nano, value)
		if err != nil {
			return nil, fmt.Errorf("%w: contracts cursor", ErrInvalidContractsCursor)
		}
		return formatTime(t), nil
	default:
		return value, nil
	}
}

// GetContractSummary returns a single contract's summary row. Like the
// Postgres implementation it aggregates the events table directly, so a
// contract that only appears in the watch list but has emitted nothing is
// reported as ErrNotFound.
func (s *SQLite) GetContractSummary(ctx context.Context, contractID string) (ContractSummary, error) {
	var (
		c        ContractSummary
		lastSeen string
	)
	err := s.db.QueryRowContext(ctx, `
		SELECT contract_id,
		       count(*),
		       min(ledger),
		       max(ledger),
		       max(created_at)
		  FROM events
		 WHERE contract_id = ?
		 GROUP BY contract_id`, contractID,
	).Scan(&c.ContractID, &c.EventCount, &c.FirstLedger, &c.LastLedger, &lastSeen)
	if errors.Is(err, sql.ErrNoRows) {
		return ContractSummary{}, ErrNotFound
	}
	if err != nil {
		return ContractSummary{}, fmt.Errorf("get contract summary %s: %w", contractID, err)
	}
	c.LastSeen = parseTime(lastSeen)
	return c, nil
}

// ContractEventTypeCounts returns per-type event counts for a single
// contract, ordered by count descending like the Postgres implementation.
// The result is a non-nil empty slice when the contract has no events, so an
// empty breakdown is distinguishable from a backend that cannot answer.
func (s *SQLite) ContractEventTypeCounts(ctx context.Context, contractID string) ([]ContractEventTypeCount, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT type, count(*)
		  FROM events
		 WHERE contract_id = ?
		 GROUP BY type
		 ORDER BY count(*) DESC`, contractID)
	if err != nil {
		return nil, fmt.Errorf("contract event type counts %s: %w", contractID, err)
	}
	defer rows.Close()

	out := make([]ContractEventTypeCount, 0)
	for rows.Next() {
		var c ContractEventTypeCount
		if err := rows.Scan(&c.Type, &c.Count); err != nil {
			return nil, fmt.Errorf("scanning contract event type count: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading contract event type counts: %w", err)
	}
	return out, nil
}

// Per-contract cursors mirror the Postgres implementation. Watched-mode
// ingestion uses them as its resume position, so a missing implementation
// here would silently fall back to the global ingestion_state row and one
// lagging contract would hold back every other watched contract — the
// failure mode issue #534 describes. UpdatedAt and updated_at are stored
// through the same padded-string convention as ingestion_state so
// byte-wise ordering matches chronological ordering.
func (s *SQLite) GetContractCursor(ctx context.Context, contractID string) (ContractCursor, error) {
	var (
		c  ContractCursor
		ts string
	)
	err := s.db.QueryRowContext(ctx,
		`SELECT contract_id, last_ingested_ledger, last_cursor, updated_at
		 FROM contract_cursors WHERE contract_id = ?`, contractID,
	).Scan(&c.ContractID, &c.LastIngestedLedger, &c.LastCursor, &ts)
	if errors.Is(err, sql.ErrNoRows) {
		return ContractCursor{}, ErrNotFound
	}
	if err != nil {
		return ContractCursor{}, fmt.Errorf("loading cursor for contract %s: %w", contractID, err)
	}
	c.UpdatedAt = parseTime(ts)
	return c, nil
}

// SaveContractCursor upserts one contract's resume position.
func (s *SQLite) SaveContractCursor(ctx context.Context, c ContractCursor) error {
	now := formatTime(time.Now().UTC())
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO contract_cursors (contract_id, last_ingested_ledger, last_cursor, updated_at)
		VALUES (?, ?, ?, ?)
		ON CONFLICT (contract_id) DO UPDATE SET
			last_ingested_ledger = excluded.last_ingested_ledger,
			last_cursor          = excluded.last_cursor,
			updated_at           = excluded.updated_at`,
		c.ContractID, c.LastIngestedLedger, c.LastCursor, now,
	)
	if err != nil {
		return fmt.Errorf("saving cursor for contract %s: %w", c.ContractID, err)
	}
	return nil
}

// DeleteContractCursor removes a contract's cursor row (used when a
// contract leaves the watch list). It returns ErrNotFound when no row
// matches so the removal of an unknown contract reads as an error rather
// than a silent no-op.
func (s *SQLite) DeleteContractCursor(ctx context.Context, contractID string) error {
	result, err := s.db.ExecContext(ctx,
		`DELETE FROM contract_cursors WHERE contract_id = ?`, contractID)
	if err != nil {
		return fmt.Errorf("deleting cursor for contract %s: %w", contractID, err)
	}
	n, _ := result.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// ListContractCursors returns every tracked per-contract resume position.
func (s *SQLite) ListContractCursors(ctx context.Context) ([]ContractCursor, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT contract_id, last_ingested_ledger, last_cursor, updated_at
		 FROM contract_cursors ORDER BY contract_id`)
	if err != nil {
		return nil, fmt.Errorf("listing contract cursors: %w", err)
	}
	defer rows.Close()
	var out []ContractCursor
	for rows.Next() {
		var (
			c  ContractCursor
			ts string
		)
		if err := rows.Scan(&c.ContractID, &c.LastIngestedLedger, &c.LastCursor, &ts); err != nil {
			return nil, fmt.Errorf("scanning contract cursor: %w", err)
		}
		c.UpdatedAt = parseTime(ts)
		out = append(out, c)
	}
	return out, rows.Err()
}

// sqliteTypeIn renders an event-type filter. SQLite has no ANY(), and the
// driver cannot bind a slice, so each type gets its own placeholder.
func sqliteTypeIn(column string, types []string, arg func(any) string) string {
	ph := make([]string, 0, len(types))
	for _, t := range types {
		ph = append(ph, arg(t))
	}
	return column + " IN (" + strings.Join(ph, ", ") + ")"
}
