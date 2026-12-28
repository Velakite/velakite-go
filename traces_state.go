package velakite

import (
	"net/http"
	"regexp"
	"strconv"
	"strings"
)

// The W3C limits of tracestate: members in the header, and the characters
// every service passes on.
const (
	maxStateMembers = 32
	maxStateLength  = 512
)

var (
	stateMember = regexp.MustCompile(`^([a-z0-9][a-z0-9_\-*/@]{0,255})=([\x20-\x2b\x2d-\x3c\x3e-\x7e]{0,255}[\x21-\x2b\x2d-\x3c\x3e-\x7e])$`)
	stateRate   = regexp.MustCompile(`^r:((?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+-]?\d+)?)$`)
)

// parseTracestate reads a W3C tracestate header: the rate the trace was
// drawn at, 0 when none of our SDKs drew it, and the other vendors' members
// as they came. Anyone can send one, so a member that isn't well formed is
// dropped, and our own (velakite=r:0.1) counts only when it is there once with
// a rate above 0 and at most 1. SDKs from before the product was renamed
// write it as viakite=r:0.1, which counts when ours gives no rate; it is
// never passed on.
func parseTracestate(h http.Header) (rate float64, others []string) {
	var ours, old []string
	for _, part := range strings.Split(strings.Join(h.Values("Tracestate"), ","), ",") {
		m := stateMember.FindStringSubmatch(strings.TrimSpace(part))
		switch {
		case m == nil:
		case m[1] == "velakite":
			ours = append(ours, m[2])
		case m[1] == "viakite":
			old = append(old, m[2])
		default:
			others = append(others, m[0])
		}
	}
	if rate = stateRateOf(ours); rate == 0 {
		rate = stateRateOf(old)
	}
	return rate, others
}

// stateRateOf reads the rate of our member's values: 0 unless there is one
// value, above 0 and at most 1.
func stateRateOf(values []string) float64 {
	if len(values) != 1 {
		return 0
	}
	m := stateRate.FindStringSubmatch(values[0])
	if m == nil {
		return 0
	}
	if r, err := strconv.ParseFloat(m[1], 64); err == nil && r > 0 && r <= 1 {
		return r
	}
	return 0
}

// tracestate writes the header a request made inside s carries next to
// traceparent: our member first when the trace is kept and its rate known,
// then the other vendors' while they fit. "" is no header.
func (s *Span) tracestate() string {
	var members []string
	length := 0
	if s.sampled && s.rate > 0 {
		members = append(members, "velakite=r:"+strconv.FormatFloat(s.rate, 'f', -1, 64))
		length = len(members[0])
	}
	for _, m := range s.others {
		length += len(m) + 1
		if len(members) >= maxStateMembers || length > maxStateLength {
			break
		}
		members = append(members, m)
	}
	return strings.Join(members, ",")
}
