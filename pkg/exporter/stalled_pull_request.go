package exporter

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/google/go-github/v84/github"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/promhippie/github_exporter/pkg/config"
	"github.com/promhippie/github_exporter/pkg/store"
)

// StalledPullRequestCollector collects pull requests which stay open for too long.
type StalledPullRequestCollector struct {
	client   *github.Client
	logger   *slog.Logger
	failures *prometheus.CounterVec
	duration *prometheus.HistogramVec
	config   config.Target
	now      func() time.Time

	Created *prometheus.Desc
}

// NewStalledPullRequestCollector returns a new StalledPullRequestCollector.
func NewStalledPullRequestCollector(logger *slog.Logger, client *github.Client, _ store.Store, failures *prometheus.CounterVec, duration *prometheus.HistogramVec, cfg config.Target) *StalledPullRequestCollector {
	if failures != nil {
		failures.WithLabelValues("stalled_pull_request").Add(0)
	}

	return &StalledPullRequestCollector{
		client:   client,
		logger:   logger.With("collector", "stalled_pull_request"),
		failures: failures,
		duration: duration,
		config:   cfg,
		now:      time.Now,

		Created: prometheus.NewDesc(
			"github_stalled_pull_request_created_timestamp",
			"Timestamp of the creation of a pull request which is still open after the configured age",
			[]string{"owner", "name", "pull_request"},
			nil,
		),
	}
}

// Metrics simply returns the list metric descriptors for generating a documentation.
func (c *StalledPullRequestCollector) Metrics() []*prometheus.Desc {
	return []*prometheus.Desc{
		c.Created,
	}
}

// Describe sends the super-set of all possible descriptors of metrics collected by this Collector.
func (c *StalledPullRequestCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.Created
}

// Collect is called by the Prometheus registry when collecting metrics.
func (c *StalledPullRequestCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), c.config.Timeout)
	defer cancel()

	now := time.Now()
	records, err := c.search(ctx)
	c.duration.WithLabelValues("stalled_pull_request").Observe(time.Since(now).Seconds())

	if err != nil {
		c.logger.Error("Failed to search pull requests",
			"err", err,
		)

		c.failures.WithLabelValues("stalled_pull_request").Inc()
		return
	}

	c.logger.Debug("Searched pull requests",
		"count", len(records),
		"duration", time.Since(now),
	)

	// Results can shift between pages, and a duplicated series fails the whole scrape.
	collected := make(map[string]bool)

	for _, record := range records {
		if c.now().Sub(record.GetCreatedAt().Time) < c.config.StalledPullRequests.After {
			continue
		}

		// Search results carry the repository only as ".../repos/{owner}/{name}".
		parts := strings.Split(record.GetRepositoryURL(), "/")

		if len(parts) < 2 {
			c.logger.Error("Invalid repository URL",
				"url", record.GetRepositoryURL(),
			)

			continue
		}

		labels := []string{
			parts[len(parts)-2],
			parts[len(parts)-1],
			strconv.Itoa(record.GetNumber()),
		}

		key := strings.Join(labels, "/")

		if collected[key] {
			continue
		}

		collected[key] = true

		ch <- prometheus.MustNewConstMetric(
			c.Created,
			prometheus.GaugeValue,
			float64(record.GetCreatedAt().Unix()),
			labels...,
		)
	}
}

func (c *StalledPullRequestCollector) search(ctx context.Context) ([]*github.Issue, error) {
	query := c.config.StalledPullRequests.Query + " is:pr is:open"
	// shortcut: the search API returns at most 1000 results, so the oldest come first; split the query if more can be open.
	opts := &github.SearchOptions{
		Sort:  "created",
		Order: "asc",
		ListOptions: github.ListOptions{
			PerPage: c.config.PerPage,
		},
	}

	var records []*github.Issue

	for {
		result, resp, err := c.client.Search.Issues(ctx, query, opts)
		closeBody(resp)

		if err != nil {
			return nil, err
		}

		if result.GetIncompleteResults() {
			return nil, errors.New("github returned incomplete search results")
		}

		records = append(records, result.Issues...)

		if resp.NextPage == 0 {
			return records, nil
		}

		opts.Page = resp.NextPage
	}
}
