package exporter

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/go-github/v84/github"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/promhippie/github_exporter/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var stalledNow = time.Date(2030, 1, 10, 12, 0, 0, 0, time.UTC)

func stalledPR(number int, age time.Duration, extra map[string]any) map[string]any {
	pr := map[string]any{
		"number":         number,
		"state":          "open",
		"repository_url": "https://api.github.com/repos/example/app",
		"created_at":     stalledNow.Add(-age).Format(time.RFC3339),
	}

	for key, value := range extra {
		pr[key] = value
	}

	return pr
}

func stalledCollector(t *testing.T, api http.HandlerFunc) (*StalledPullRequestCollector, *prometheus.CounterVec) {
	t.Helper()

	server := httptest.NewServer(api)
	t.Cleanup(server.Close)

	client := github.NewClient(server.Client())
	baseURL, err := url.Parse(server.URL + "/")
	require.NoError(t, err)
	client.BaseURL = baseURL

	failures := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "failures"}, []string{"collector"})
	duration := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "duration"}, []string{"collector"})

	collector := NewStalledPullRequestCollector(slog.Default(), client, nil, failures, duration, config.Target{
		Timeout: time.Minute,
		PerPage: 100,
		StalledPullRequests: config.StalledPullRequests{
			Query: "user:example head:copier-update/template",
			After: 24 * time.Hour,
		},
	})
	collector.now = func() time.Time { return stalledNow }

	return collector, failures
}

func writeSearchResult(t *testing.T, w http.ResponseWriter, incomplete bool, items ...map[string]any) {
	t.Helper()

	assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
		"incomplete_results": incomplete,
		"items":              items,
	}))
}

// gatherSeries renders every series as "name{labels} value".
func gatherSeries(t *testing.T, c prometheus.Collector) []string {
	t.Helper()

	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(c)

	families, err := registry.Gather()
	require.NoError(t, err)

	series := []string{}

	for _, family := range families {
		for _, metric := range family.GetMetric() {
			labels := []string{}

			for _, label := range metric.GetLabel() {
				labels = append(labels, label.GetName()+"="+label.GetValue())
			}

			series = append(series, fmt.Sprintf("%s{%s} %.0f", family.GetName(), strings.Join(labels, ","), metric.GetGauge().GetValue()))
		}
	}

	return series
}

func stalledSeries(number int, age time.Duration) string {
	return fmt.Sprintf(
		"github_stalled_pull_request_created_timestamp{name=app,owner=example,pull_request=%d} %d",
		number,
		stalledNow.Add(-age).Unix(),
	)
}

func TestStalledPullRequestCollectorReportsEveryKindOfStall(t *testing.T) {
	collector, _ := stalledCollector(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/search/issues", r.URL.Path)
		assert.Equal(t, "user:example head:copier-update/template is:pr is:open", r.URL.Query().Get("q"))
		assert.Equal(t, "created", r.URL.Query().Get("sort"))
		assert.Equal(t, "asc", r.URL.Query().Get("order"))

		// Neither draft state nor a recent update may exclude a stalled pull request.
		writeSearchResult(t, w, false,
			// Conflict.
			stalledPR(1, 72*time.Hour, map[string]any{"draft": true}),
			// Content loss.
			stalledPR(2, 48*time.Hour, map[string]any{"draft": true, "updated_at": stalledNow.Format(time.RFC3339)}),
			// CI failure.
			stalledPR(3, 24*time.Hour, map[string]any{"draft": false}),
		)
	})

	assert.ElementsMatch(t, []string{
		stalledSeries(1, 72*time.Hour),
		stalledSeries(2, 48*time.Hour),
		stalledSeries(3, 24*time.Hour),
	}, gatherSeries(t, collector))
}

func TestStalledPullRequestCollectorKeepsSeriesAcrossUpdates(t *testing.T) {
	extra := map[string]any{"title": "Update template from v1.0.0 to v1.1.0", "draft": true, "updated_at": "2030-01-08T00:00:00Z"}
	collector, _ := stalledCollector(t, func(w http.ResponseWriter, _ *http.Request) {
		writeSearchResult(t, w, false, stalledPR(1, 72*time.Hour, extra))
	})

	before := gatherSeries(t, collector)
	extra = map[string]any{"title": "Update template from v1.0.0 to v1.2.0", "draft": false, "updated_at": "2030-01-10T00:00:00Z"}

	assert.Equal(t, before, gatherSeries(t, collector))
	assert.Equal(t, []string{stalledSeries(1, 72*time.Hour)}, before)
}

func TestStalledPullRequestCollectorSkipsHealthyPullRequests(t *testing.T) {
	collector, _ := stalledCollector(t, func(w http.ResponseWriter, r *http.Request) {
		items := []map[string]any{stalledPR(2, 24*time.Hour-time.Second, nil)}

		// Like GitHub, return the merged pull request unless the query excludes it.
		if !strings.Contains(r.URL.Query().Get("q"), "is:open") {
			items = append(items, stalledPR(1, 72*time.Hour, map[string]any{"state": "closed"}))
		}

		writeSearchResult(t, w, false, items...)
	})

	assert.Empty(t, gatherSeries(t, collector))
}

func TestStalledPullRequestCollectorReadsEveryPageOnce(t *testing.T) {
	collector, _ := stalledCollector(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page") == "" {
			w.Header().Set("Link", `<https://api.github.com/search/issues?page=2>; rel="next"`)
			writeSearchResult(t, w, false, stalledPR(1, 72*time.Hour, nil))

			return
		}

		// The first result shifted onto the second page.
		writeSearchResult(t, w, false, stalledPR(1, 72*time.Hour, nil), stalledPR(2, 48*time.Hour, nil))
	})

	assert.ElementsMatch(t, []string{
		stalledSeries(1, 72*time.Hour),
		stalledSeries(2, 48*time.Hour),
	}, gatherSeries(t, collector))
}

func TestStalledPullRequestCollectorDropsPartialResults(t *testing.T) {
	firstPage := func(t *testing.T, w http.ResponseWriter) {
		w.Header().Set("Link", `<https://api.github.com/search/issues?page=2>; rel="next"`)
		writeSearchResult(t, w, false, stalledPR(1, 72*time.Hour, nil))
	}

	tests := map[string]func(*testing.T, http.ResponseWriter){
		"request error": func(_ *testing.T, w http.ResponseWriter) {
			w.WriteHeader(http.StatusInternalServerError)
		},
		"incomplete results": func(t *testing.T, w http.ResponseWriter) {
			writeSearchResult(t, w, true, stalledPR(2, 72*time.Hour, nil))
		},
	}

	for name, secondPage := range tests {
		t.Run(name, func(t *testing.T) {
			collector, failures := stalledCollector(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("page") == "" {
					firstPage(t, w)
					return
				}

				secondPage(t, w)
			})

			assert.Empty(t, gatherSeries(t, collector))

			registry := prometheus.NewPedanticRegistry()
			registry.MustRegister(failures)
			families, err := registry.Gather()
			require.NoError(t, err)
			assert.InDelta(t, 1, families[0].GetMetric()[0].GetCounter().GetValue(), 0)
		})
	}
}
