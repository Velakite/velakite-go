package velakite

import (
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// maxStatement is how much of a database statement is read, in bytes.
const maxStatement = 8192

var (
	// Where "…" is a quoted name. Anywhere else it may be a string, so it is hidden.
	quotedNames = regexp.MustCompile(`^(postgres|cockroach|redshift|oracle|mssql|sqlserver|microsoft\.sql_server|db2|snowflake|trino)`)
	// Where a backslash is an ordinary character in '…' (Postgres' E'…' aside).
	plainBackslash = regexp.MustCompile(`^(postgres|cockroach|redshift|oracle|mssql|sqlserver|microsoft\.sql_server|db2|sqlite|trino)`)
	// Where [name] is a quoted name.
	bracketNames = regexp.MustCompile(`^(mssql|sqlserver|microsoft\.sql_server|sqlite)`)
	hashComments = regexp.MustCompile(`^(mysql|mariadb)`)
	caches       = regexp.MustCompile(`^(redis|valkey|memcached)`)

	numberAt    = regexp.MustCompile(`^(?:0[xX][0-9a-fA-F]+|(?:\d[\d_]*\.?\d*|\.\d+)(?:[eE][+-]?\d+)?)`)
	dollarTagAt = regexp.MustCompile(`^\$(?:[A-Za-z_]\w*)?\$`)
	quoted      = regexp.MustCompile(`'[^']*(?:'|$)|"[^"]*(?:"|$)`)
)

// scrubStatement puts ? in place of every string and number in a database
// statement and takes comments out, before the statement leaves the
// process. Placeholders ($1, ?) and names stay. When it can't tell where a
// string ends, the rest of the statement goes: hiding too much is safe,
// hiding too little is not. A cache command keeps only its name. The Node
// SDK has the same rules in src/tracing/scrub.ts; change both.
func scrubStatement(s, system string) string {
	system = strings.ToLower(system)
	s = s[:min(len(s), maxStatement)]
	if caches.MatchString(system) {
		words := strings.Fields(s)
		if len(words) > 1 {
			return words[0] + " ?"
		}
		return strings.Join(words, "")
	}
	names, brackets := quotedNames.MatchString(system), bracketNames.MatchString(system)
	var out strings.Builder
	for i := 0; i < len(s); {
		c := s[i]
		end := -1
		switch {
		case commentEnd(s, i, system) > i:
			i = commentEnd(s, i, system)
			out.WriteByte(' ')
			continue
		case c == '\'' || (c == '"' && !names):
			end = stringEnd(s, i, system, endsWithE(out.String()))
			out.WriteByte('?')
		case c == '"' || c == '`' || (c == '[' && brackets):
			closing := c
			if c == '[' {
				closing = ']'
			}
			if n := strings.IndexByte(s[i+1:], closing); n >= 0 {
				end = i + n + 2
				out.WriteString(s[i:end])
			} else {
				out.WriteByte('?')
			}
		case c == '$' && dollarTagAt.MatchString(s[i:]):
			tag := dollarTagAt.FindString(s[i:])
			if n := strings.Index(s[i+len(tag):], tag); n >= 0 {
				end = i + n + 2*len(tag)
			}
			out.WriteByte('?')
		case (c == '.' || c >= '0' && c <= '9') && numberAt.MatchString(s[i:]):
			end = i + len(numberAt.FindString(s[i:]))
			out.WriteByte('?')
		default:
			end = wordEnd(s, i)
			out.WriteString(s[i:end])
		}
		if end < 0 {
			break // the string never ends
		}
		i = end
	}
	return cut(strings.Join(strings.Fields(out.String()), " "), maxSpanValue)
}

func isWord(r rune) bool {
	return r == '_' || r == '$' || r == '@' || unicode.IsLetter(r) || unicode.IsNumber(r)
}

// wordEnd is the index after the word at i, or after the one character
// there when it is no word.
func wordEnd(s string, i int) int {
	start := i
	for i < len(s) {
		r, size := utf8.DecodeRuneInString(s[i:])
		if !isWord(r) {
			if i == start {
				return i + size
			}
			return i
		}
		i += size
	}
	return i
}

// endsWithE says whether out ends in a lone E, Postgres' mark for a string
// with escapes.
func endsWithE(out string) bool {
	if !strings.HasSuffix(out, "e") && !strings.HasSuffix(out, "E") {
		return false
	}
	r, _ := utf8.DecodeLastRuneInString(out[:len(out)-1])
	return len(out) == 1 || !isWord(r)
}

// commentEnd is where the comment starting at i ends, or i when none does.
func commentEnd(s string, i int, system string) int {
	rest := s[i:]
	switch {
	case strings.HasPrefix(rest, "/*"):
		if n := strings.Index(rest[2:], "*/"); n >= 0 {
			return i + n + 4
		}
		return len(s)
	case strings.HasPrefix(rest, "--"), rest[0] == '#' && hashComments.MatchString(system):
		if n := strings.IndexByte(rest, '\n'); n >= 0 {
			return i + n + 1
		}
		return len(s)
	}
	return i
}

// stringEnd is the index after the string starting at i, or -1 when it has
// no end or, in a database we don't know, a backslash before a quote leaves
// the end in doubt.
func stringEnd(s string, i int, system string, escapes bool) int {
	quote := s[i]
	plain := plainBackslash.MatchString(system) && !escapes
	for j := i + 1; j < len(s); j++ {
		switch {
		case s[j] == '\\' && !plain:
			if system == "" && j+1 < len(s) && s[j+1] == quote {
				return -1
			}
			j++
		case s[j] == quote:
			if j+1 >= len(s) || s[j+1] != quote {
				return j + 1
			}
			j++
		}
	}
	return -1
}

// scrubQuoted puts ? in place of what a database's error message quotes: it
// repeats values ("Duplicate entry 'a@b.co' for key").
func scrubQuoted(s string) string { return quoted.ReplaceAllString(s, "?") }

var idPart = regexp.MustCompile(`(?i)^(?:\d+|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|[0-7][0-9a-hjkmnp-tv-z]{25}|[0-9a-f]{16,})$`)

// cleanPath puts :id in place of ids in a path.
func cleanPath(path string) string {
	if path = path[:min(len(path), 1024)]; path == "" {
		return "/"
	}
	parts := strings.Split(path, "/")
	for i, p := range parts {
		if len(p) > 0 && idPart.MatchString(p) {
			parts[i] = ":id"
		}
	}
	return strings.Join(parts, "/")
}

var userinfo = regexp.MustCompile(`^([A-Za-z][A-Za-z0-9+.-]*://)[^/]*@`)

// cleanURL cuts the query, the fragment and a name and password from an address.
func cleanURL(u string) string {
	if i := strings.IndexAny(u, "?#"); i >= 0 {
		u = u[:i]
	}
	return userinfo.ReplaceAllString(u, "$1")
}
