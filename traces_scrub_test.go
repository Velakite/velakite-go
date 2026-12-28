package velakite

import (
	"strings"
	"testing"
)

// The same cases are in sdks/node/src/tracing/scrub.test.ts.
func TestScrubStatement(t *testing.T) {
	for _, c := range []struct{ system, text, want string }{
		{"postgresql", "SELECT * FROM t1 WHERE a = 'x' AND b = 12.5e3 AND c = $1", "SELECT * FROM t1 WHERE a = ? AND b = ? AND c = $1"},
		{"postgresql", `SELECT "Col 1" FROM "users" WHERE n = 'O''Brien'`, `SELECT "Col 1" FROM "users" WHERE n = ?`},
		{"postgresql", `SELECT 'C:\', 'secret'`, "SELECT ?, ?"},
		{"postgresql", `SELECT E'it\'s secret', 1`, "SELECT E?, ?"},
		{"postgresql", "SELECT $$secret$$, $tag$it's $$ secret$tag$, 2", "SELECT ?, ?, ?"},
		{"postgresql", "SELECT 1 -- don't\n, 'secret' /* it's */ FROM t", "SELECT ? , ? FROM t"},
		{"mysql", "SELECT * FROM `t 2` WHERE a = \"secret\" AND b = 'it\\'s secret' # it's\n AND c = 0xFF", "SELECT * FROM `t 2` WHERE a = ? AND b = ? AND c = ?"},
		{"mssql", "SELECT [it's] FROM t WHERE a = N'secret'", "SELECT [it's] FROM t WHERE a = N?"},
		{"sqlite", `SELECT * FROM t WHERE a = "secret" AND b = ?`, "SELECT * FROM t WHERE a = ? AND b = ?"},
		{"", `{"email": "a@b.co", "n": -5}`, "{?: ?, ?: -?}"},
		{"", `SELECT 'it\'s secret', 'more'`, "SELECT ?"},
		{"", "SELECT 'never closed secret", "SELECT ?"},
		{"redis", "SET user:1 secret EX 10", "SET ?"},
		{"redis", "PING", "PING"},
	} {
		if got := scrubStatement(c.text, c.system); got != c.want {
			t.Errorf("%s: %s\n got %s\nwant %s", c.system, c.text, got, c.want)
		}
	}
	huge := scrubStatement("INSERT INTO t VALUES "+strings.Repeat("('secret', 1),", 100000), "postgresql")
	if len(huge) > maxSpanValue || strings.Contains(huge, "secret") {
		t.Errorf("a huge statement kept %d bytes", len(huge))
	}
}

func FuzzScrubStatement(f *testing.F) {
	f.Add("SELECT 'a' -- x", "postgresql")
	f.Add("\"\\'$a$\x80[", "")
	f.Fuzz(func(_ *testing.T, text, system string) { scrubStatement(text, system) })
}

func TestCleanAddresses(t *testing.T) {
	for in, want := range map[string]string{
		"/orders/123/items": "/orders/:id/items", "/v2/orders": "/v2/orders", "": "/",
		"/u/3f2b8c1e-1111-4222-8333-444455556666/01ARZ3NDEKTSV4RRFFQ69G5FAV/deadbeefdeadbeef": "/u/:id/:id/:id",
	} {
		if got := cleanPath(in); got != want {
			t.Errorf("cleanPath(%q) = %q, want %q", in, got, want)
		}
	}
	if got := cleanURL("https://me:pw@acme.com/a?b#c"); got != "https://acme.com/a" {
		t.Errorf("cleanURL = %q", got)
	}
}
