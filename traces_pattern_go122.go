//go:build !go1.23

package velakite

import "net/http"

// requestPattern is "": Go 1.22's http.ServeMux doesn't tell its pattern.
func requestPattern(*http.Request) string { return "" }
