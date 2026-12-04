package main

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Exposed at /metrics for Prometheus to scrape.
var (
	registerTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "regrush_inventory_register_total",
		Help: "Registration answers from an inventory shard, by strategy and status.",
	}, []string{"strategy", "status"})

	registerDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "regrush_inventory_register_duration_seconds",
		Help:    "Time an inventory shard spends answering one registration.",
		Buckets: prometheus.ExponentialBuckets(0.00005, 2, 16), // 50µs to ~1.6s
	}, []string{"strategy"})

	occConflicts = promauto.NewCounter(prometheus.CounterOpts{
		Name: "regrush_inventory_occ_conflicts_total",
		Help: "Failed compare-and-swap attempts (OCC strategy only).",
	})

	routerDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "regrush_router_forward_duration_seconds",
		Help:    "Round trip from the router to a shard.",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16), // 100µs to ~3.3s
	}, []string{"shard"})

	routerErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "regrush_router_shard_errors_total",
		Help: "Requests the router could not deliver to a shard.",
	}, []string{"shard"})
)
