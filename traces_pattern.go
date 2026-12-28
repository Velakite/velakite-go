//go:build go1.23

package velakite

import "net/http"

// requestPattern is the pattern http.ServeMux matched for r, or "".
func requestPattern(r *http.Request) string { return r.Pattern }
