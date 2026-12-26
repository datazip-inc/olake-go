package telemetry

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

type ipRoundTripper struct {
	status int
	body   string
}

func (r ipRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: r.status,
		Status:     http.StatusText(r.status),
		Body:       io.NopCloser(strings.NewReader(r.body)),
		Header:     make(http.Header),
		Request:    req,
	}, nil
}

func TestGetOutboundIP(t *testing.T) {
	orig := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = orig })

	tests := []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{"ok with trailing newline", http.StatusOK, "203.0.113.7\n", "203.0.113.7"},
		{"rate limited error page", http.StatusTooManyRequests, "<html>slow down</html>", ipNotFoundPlaceholder},
		{"server error page", http.StatusBadGateway, "Bad Gateway", ipNotFoundPlaceholder},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			http.DefaultTransport = ipRoundTripper{status: tt.status, body: tt.body}
			assert.Equal(t, tt.want, getOutboundIP())
		})
	}
}
