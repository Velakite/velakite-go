package velakite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
)

// oldDriver knows only what database/sql has asked for since Go 1.0: every
// query is prepared, without contexts.
type oldDriver struct{ log *[]string }

func (d oldDriver) Open(string) (driver.Conn, error) { return &oldConn{log: d.log}, nil }

type oldConn struct{ log *[]string }

func (c *oldConn) note(s string) { *c.log = append(*c.log, s) }
func (c *oldConn) Prepare(q string) (driver.Stmt, error) {
	c.note("prepare")
	return &oldStmt{c, q}, nil
}
func (c *oldConn) Close() error              { return nil }
func (c *oldConn) Begin() (driver.Tx, error) { c.note("begin"); return oldTx{c}, nil }

type oldTx struct{ c *oldConn }

func (t oldTx) Commit() error   { t.c.note("commit"); return nil }
func (t oldTx) Rollback() error { t.c.note("rollback"); return nil }

type oldStmt struct {
	c *oldConn
	q string
}

func (s *oldStmt) Close() error  { return nil }
func (s *oldStmt) NumInput() int { return strings.Count(s.q, "?") }
func (s *oldStmt) Exec(args []driver.Value) (driver.Result, error) {
	if strings.Contains(s.q, "broken") {
		return nil, errors.New("Duplicate entry 'a@b.co' for key 'email'")
	}
	return driver.RowsAffected(len(args)), nil
}
func (s *oldStmt) Query([]driver.Value) (driver.Rows, error) { return &oneRow{}, nil }

type oneRow struct{ done bool }

func (*oneRow) Columns() []string { return []string{"n"} }
func (*oneRow) Close() error      { return nil }
func (r *oneRow) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done, dest[0] = true, int64(7)
	return nil
}

// newConn is a current driver's connection: it takes contexts and checks
// its own arguments.
type newConn struct{ oldConn }

func (c *newConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	c.note("query")
	return &oneRow{}, nil
}
func (c *newConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	c.note("exec")
	return driver.RowsAffected(1), nil
}
func (c *newConn) CheckNamedValue(*driver.NamedValue) error { c.note("check"); return nil }
func (c *newConn) Ping(context.Context) error               { c.note("ping"); return nil }

type newDriver struct{ log *[]string }

func (d newDriver) Open(string) (driver.Conn, error) { return &newConn{oldConn(d)}, nil }

var oldLog, newLog []string

func init() {
	sql.Register("velakite-old-mysql", oldDriver{&oldLog})
	sql.Register("velakite-new-postgres", newDriver{&newLog})
}

func TestQueriesOfAnOldDriver(t *testing.T) {
	c, at := tracedClient(t, Options{})
	db, err := c.OpenDB("velakite-old-mysql", "dsn")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx, root := c.StartSpan(context.Background(), "root")
	var n int
	if err := db.QueryRowContext(ctx, "SELECT n FROM `orders` WHERE email = 'a@b.co' AND id = ?", 5).Scan(&n); err != nil || n != 7 {
		t.Fatalf("n = %d, %v", n, err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO broken VALUES (?)", "a@b.co"); err == nil || !strings.Contains(err.Error(), "a@b.co") {
		t.Errorf("the program's error = %v", err)
	}
	_ = tx.Rollback()
	if _, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true}); err == nil {
		t.Error("a read-only transaction was promised by a driver without them")
	}
	if _, err := db.ExecContext(ctx, "UPDATE t SET a = ?", sql.Named("a", 1)); err == nil {
		t.Error("a named argument was taken by a driver without them")
	}
	if _, err := db.Exec("DELETE FROM t"); err != nil { // no context, no span
		t.Error(err)
	}
	root.End()

	spans := at.flushed(t, c)
	s := named(t, spans, "SELECT orders", kindClient)
	want := map[string]any{"velakite.sample_rate": 1.0, "db.system.name": "mysql", "db.operation.name": "SELECT",
		"db.query.text": "SELECT n FROM `orders` WHERE email = ? AND id = ?"}
	for k, v := range want {
		if s.attributes[k] != v {
			t.Errorf("%s = %v, want %v", k, s.attributes[k], v)
		}
	}
	if s.parentID != root.SpanID() || len(s.attributes) != len(want) {
		t.Errorf("span = %+v", s)
	}
	b := named(t, spans, "INSERT broken", kindClient)
	if !b.failed || b.message != "Duplicate entry ? for key ?" || b.errors[0]["exception.message"] != b.message {
		t.Errorf("failed query = %+v", b)
	}
	for _, s := range spans {
		if strings.HasPrefix(s.name, "DELETE") {
			t.Error("a query without a span in its context was traced")
		}
	}
}

func TestQueriesOfACurrentDriver(t *testing.T) {
	c, at := tracedClient(t, Options{})
	db, err := c.OpenDB("velakite-new-postgres", "dsn")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	newLog = nil
	ctx, root := c.StartSpan(context.Background(), "root")
	if err := db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE "users" SET a = $1`, 1); err != nil {
		t.Fatal(err)
	}
	stmt, err := db.PrepareContext(ctx, "SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if rows, err := stmt.QueryContext(ctx); err == nil {
			_ = rows.Close()
		}
	}
	_ = stmt.Close()
	root.End()
	if want := []string{"ping", "check", "exec", "prepare"}; !slices.Equal(newLog, want) {
		t.Errorf("the driver saw %v, want %v", newLog, want)
	}
	spans := at.flushed(t, c)
	if len(spans) != 4 {
		t.Fatalf("spans = %+v", spans)
	}
	named(t, spans, "UPDATE users", kindClient)
	if s := named(t, spans, "SELECT", kindClient); s.attributes["db.query.text"] != "SELECT ?" || s.attributes["db.system.name"] != "postgresql" {
		t.Errorf("prepared = %v", s.attributes)
	}
	conn, _ := db.Conn(ctx)
	defer func() { _ = conn.Close() }()
	_ = conn.Raw(func(dc any) error {
		if _, ok := dc.(interface{ Unwrap() driver.Conn }).Unwrap().(*newConn); !ok {
			t.Error("Unwrap doesn't give the driver's connection")
		}
		return nil
	})
}

func TestStatementName(t *testing.T) {
	for query, want := range map[string]string{
		"select * from public.orders o join x": "SELECT public.orders", "INSERT INTO `a` VALUES (?)": "INSERT a",
		"(SELECT ?)": "SELECT", "WITH x AS (SELECT * FROM y) SELECT": "WITH y", "": "QUERY", "CREATE TABLE IF NOT EXISTS t (a int)": "CREATE t",
	} {
		op, target := statementName(query)
		if got := strings.TrimSpace(op + " " + target); got != want {
			t.Errorf("%q: %q, want %q", query, got, want)
		}
	}
}
