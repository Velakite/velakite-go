package velakite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"regexp"
	"strings"
	"time"
)

// OpenDB is sql.Open with every query traced. Use the driver's name and
// data source as before:
//
//	db, err := client.OpenDB("postgres", os.Getenv("DATABASE_URL"))
//
// Queries become spans when their context carries one, so call
// db.QueryContext(ctx, …), not db.Query(…). Values in a statement are
// replaced with ? before it is sent, and arguments are never read. With
// tracing off it is sql.Open.
func (c *Client) OpenDB(driverName, dataSource string) (*sql.DB, error) {
	db, err := sql.Open(driverName, dataSource)
	if err != nil || c.traces == nil {
		return db, err
	}
	d := db.Driver()
	_ = db.Close() // nothing is connected yet
	connector, err := connectorOf(d, dataSource)
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(c.WrapConnector(connector, systemOf(driverName))), nil
}

// WrapConnector traces the queries of a driver.Connector, for programs that
// call sql.OpenDB themselves. system is the database as OpenTelemetry names
// it: postgresql, mysql, sqlite, microsoft.sql_server.
func (c *Client) WrapConnector(connector driver.Connector, system string) driver.Connector {
	if c.traces == nil {
		return connector
	}
	return &tracedConnector{Connector: connector, db: &tracedDB{tracer: c.traces, system: system}}
}

// WrapDriver traces the queries of a driver, to register under a name of
// its own:
//
//	sql.Register("postgres-traced", client.WrapDriver(&pq.Driver{}, "postgresql"))
func (c *Client) WrapDriver(d driver.Driver, system string) driver.Driver {
	if c.traces == nil {
		return d
	}
	return &tracedDriver{Driver: d, db: &tracedDB{tracer: c.traces, system: system}}
}

// tracedDB is what every connection of one wrapped database shares.
type tracedDB struct {
	tracer *tracer
	system string
}

// record makes the span of a finished statement. A statement the driver
// passed on (ErrSkip) comes back as a prepared one and is recorded then.
func (d *tracedDB) record(ctx context.Context, query string, start time.Time, err error) {
	if errors.Is(err, driver.ErrSkip) {
		return
	}
	parent := SpanFromContext(ctx)
	if parent == nil || !parent.sampled {
		return
	}
	s := d.tracer.start(ctx, "", kindClient, nil)
	if s == nil {
		return
	}
	s.start = s.origin.Add(start.Sub(s.origin))
	operation, target := statementName(scrubStatement(query, d.system))
	s.name = strings.TrimSpace(operation + " " + target)
	s.SetAttribute("db.system.name", d.system)
	s.SetAttribute("db.query.text", query[:min(len(query), maxSpanValue)])
	s.SetAttribute("db.operation.name", operation)
	if err != nil && !errors.Is(err, io.EOF) {
		s.RecordError(err)
	}
	s.End()
}

var statementPattern = regexp.MustCompile(`(?i)^[\s(]*([a-z]+)`)

var targetPattern = regexp.MustCompile("(?i)\\b(?:from|into|update|table)\\s+(?:only\\s+|if\\s+(?:not\\s+)?exists\\s+)?([\\w.\"`\\[\\]]+)")

// statementName finds a statement's operation and first table, for the
// span's name: "SELECT orders".
func statementName(query string) (operation, target string) {
	if m := statementPattern.FindStringSubmatch(query); m != nil {
		operation = strings.ToUpper(m[1])
	}
	if m := targetPattern.FindStringSubmatch(query); m != nil {
		target = strings.NewReplacer(`"`, "", "`", "", "[", "", "]", "").Replace(m[1])
	}
	if operation == "" {
		operation = "QUERY"
	}
	return operation, target
}

// systemOf names the database behind a driver's usual name.
func systemOf(driverName string) string {
	n := strings.ToLower(driverName)
	for _, known := range []struct{ part, system string }{
		{"postgres", "postgresql"}, {"pgx", "postgresql"}, {"pq", "postgresql"}, {"cockroach", "cockroachdb"},
		{"mysql", "mysql"}, {"mariadb", "mariadb"}, {"sqlite", "sqlite"}, {"libsql", "sqlite"},
		{"sqlserver", "microsoft.sql_server"}, {"mssql", "microsoft.sql_server"},
		{"clickhouse", "clickhouse"}, {"oracle", "oracle.db"}, {"godror", "oracle.db"}, {"snowflake", "snowflake"},
	} {
		if strings.Contains(n, known.part) {
			return known.system
		}
	}
	return "other_sql"
}

// connectorOf makes the connector sql.Open would.
func connectorOf(d driver.Driver, dataSource string) (driver.Connector, error) {
	if dc, ok := d.(driver.DriverContext); ok {
		return dc.OpenConnector(dataSource)
	}
	return plainConnector{d, dataSource}, nil
}

// plainConnector connects with a driver that has no connector of its own.
type plainConnector struct {
	driver     driver.Driver
	dataSource string
}

func (p plainConnector) Connect(context.Context) (driver.Conn, error) {
	return p.driver.Open(p.dataSource)
}
func (p plainConnector) Driver() driver.Driver { return p.driver }

type tracedConnector struct {
	driver.Connector
	db *tracedDB
}

func (t *tracedConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := t.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &tracedConn{Conn: conn, db: t.db}, nil
}

// Close closes the connector when it can be, as sql.DB.Close does.
func (t *tracedConnector) Close() error {
	if c, ok := t.Connector.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

type tracedDriver struct {
	driver.Driver
	db *tracedDB
}

func (t *tracedDriver) Open(name string) (driver.Conn, error) {
	conn, err := t.Driver.Open(name)
	if err != nil {
		return nil, err
	}
	return &tracedConn{Conn: conn, db: t.db}, nil
}

func (t *tracedDriver) OpenConnector(name string) (driver.Connector, error) {
	connector, err := connectorOf(t.Driver, name)
	if err != nil {
		return nil, err
	}
	return &tracedConnector{Connector: connector, db: t.db}, nil
}
