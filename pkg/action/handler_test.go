package action

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/google/go-github/v84/github"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/promhippie/github_exporter/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHandlerRegistersStalledPullRequestCollectorOnlyWithQuery(t *testing.T) {
	// handler registers into the package registry, which panics on a second registration.
	original := registry
	registry = prometheus.NewRegistry()
	t.Cleanup(func() { registry = original })

	calls := 0
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		_, _ = io.WriteString(w, `{"items":[]}`)
	}))
	t.Cleanup(api.Close)

	client := github.NewClient(api.Client())
	baseURL, err := url.Parse(api.URL + "/")
	require.NoError(t, err)
	client.BaseURL = baseURL

	scrape := func(query string) {
		cfg := config.Load()
		cfg.Server.Path = "/metrics"
		cfg.Target.Timeout = time.Minute
		cfg.Target.StalledPullRequests.Query = query

		response := httptest.NewRecorder()
		handler(cfg, nil, slog.Default(), client, nil).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		require.Equal(t, http.StatusOK, response.Code)
	}

	scrape("")
	assert.Equal(t, 0, calls)

	scrape("user:example")
	assert.Equal(t, 1, calls)
}
