package velakite

import (
	"context"
	"database/sql/driver"
	"errors"
	"time"
)

// tracedConn is a driver's connection with its statements traced.
// database/sql asks a connection what it can do by its methods, so each
// optional one is here and, when the driver lacks it, answers what
// database/sql would have done itself.
type tracedConn struct {
	driver.Conn
	db *tracedDB
}

// Unwrap is the driver's own connection, for sql.Conn.Raw.
func (c *tracedConn) Unwrap() driver.Conn { return c.Conn }

func (c *tracedConn) Ping(ctx context.Context) error {
	if p, ok := c.Conn.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}

func (c *tracedConn) ResetSession(ctx context.Context) error {
	if r, ok := c.Conn.(driver.SessionResetter); ok {
		return r.ResetSession(ctx)
	}
	return nil
}

func (c *tracedConn) IsValid() bool {
	if v, ok := c.Conn.(driver.Validator); ok {
		return v.IsValid()
	}
	return true
}

func (c *tracedConn) CheckNamedValue(v *driver.NamedValue) error {
	if n, ok := c.Conn.(driver.NamedValueChecker); ok {
		return n.CheckNamedValue(v)
	}
	return driver.ErrSkip
}

func (c *tracedConn) BeginTx(ctx context.Context, o driver.TxOptions) (driver.Tx, error) {
	if b, ok := c.Conn.(driver.ConnBeginTx); ok {
		return b.BeginTx(ctx, o)
	}
	if o.Isolation != 0 {
		return nil, errors.New("sql: driver does not support non-default isolation level")
	}
	if o.ReadOnly {
		return nil, errors.New("sql: driver does not support read-only transactions")
	}
	tx, err := c.Conn.Begin() //nolint:staticcheck // the only way into an older driver
	if err == nil && ctx.Err() != nil {
		_ = tx.Rollback()
		return nil, ctx.Err()
	}
	return tx, err
}

func (c *tracedConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	var stmt driver.Stmt
	var err error
	if p, ok := c.Conn.(driver.ConnPrepareContext); ok {
		stmt, err = p.PrepareContext(ctx, query)
	} else if stmt, err = c.Conn.Prepare(query); err == nil && ctx.Err() != nil {
		_ = stmt.Close()
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, err
	}
	traced := &tracedStmt{Stmt: stmt, conn: c, query: query}
	if cc, ok := stmt.(driver.ColumnConverter); ok { //nolint:staticcheck // older drivers still have it
		return &convertingStmt{traced, cc}, nil
	}
	return traced, nil
}

func (c *tracedConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *tracedConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	start := time.Now()
	var res driver.Result
	err := driver.ErrSkip
	if e, ok := c.Conn.(driver.ExecerContext); ok {
		res, err = e.ExecContext(ctx, query, args)
	} else if e, ok := c.Conn.(driver.Execer); ok { //nolint:staticcheck // older drivers still have it
		var values []driver.Value
		if values, err = plainValues(ctx, args); err == nil {
			res, err = e.Exec(query, values)
		}
	}
	c.db.record(ctx, query, start, err)
	return res, err
}

func (c *tracedConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	start := time.Now()
	var rows driver.Rows
	err := driver.ErrSkip
	if q, ok := c.Conn.(driver.QueryerContext); ok {
		rows, err = q.QueryContext(ctx, query, args)
	} else if q, ok := c.Conn.(driver.Queryer); ok { //nolint:staticcheck // older drivers still have it
		var values []driver.Value
		if values, err = plainValues(ctx, args); err == nil {
			rows, err = q.Query(query, values)
		}
	}
	c.db.record(ctx, query, start, err)
	return rows, err
}

// tracedStmt is a prepared statement whose runs are traced.
type tracedStmt struct {
	driver.Stmt
	conn  *tracedConn
	query string
}

func (s *tracedStmt) CheckNamedValue(v *driver.NamedValue) error {
	if n, ok := s.Stmt.(driver.NamedValueChecker); ok {
		return n.CheckNamedValue(v)
	}
	return s.conn.CheckNamedValue(v)
}

func (s *tracedStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	start := time.Now()
	var res driver.Result
	var err error
	if e, ok := s.Stmt.(driver.StmtExecContext); ok {
		res, err = e.ExecContext(ctx, args)
	} else {
		var values []driver.Value
		if values, err = plainValues(ctx, args); err == nil {
			res, err = s.Stmt.Exec(values) //nolint:staticcheck // the only way into an older driver
		}
	}
	s.conn.db.record(ctx, s.query, start, err)
	return res, err
}

func (s *tracedStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	start := time.Now()
	var rows driver.Rows
	var err error
	if q, ok := s.Stmt.(driver.StmtQueryContext); ok {
		rows, err = q.QueryContext(ctx, args)
	} else {
		var values []driver.Value
		if values, err = plainValues(ctx, args); err == nil {
			rows, err = s.Stmt.Query(values) //nolint:staticcheck // the only way into an older driver
		}
	}
	s.conn.db.record(ctx, s.query, start, err)
	return rows, err
}

// convertingStmt is a tracedStmt of a driver that converts arguments per column.
type convertingStmt struct {
	*tracedStmt
	converter driver.ColumnConverter //nolint:staticcheck // older drivers still have it
}

func (s *convertingStmt) ColumnConverter(i int) driver.ValueConverter {
	return s.converter.ColumnConverter(i)
}

// plainValues gives a driver without contexts its arguments, as
// database/sql does: names aren't supported, and a context that is over
// stops the call.
func plainValues(ctx context.Context, args []driver.NamedValue) ([]driver.Value, error) {
	values := make([]driver.Value, len(args))
	for i, a := range args {
		if a.Name != "" {
			return nil, errors.New("sql: driver does not support the use of Named Parameters")
		}
		values[i] = a.Value
	}
	return values, ctx.Err()
}
