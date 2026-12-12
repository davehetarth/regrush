package main

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Metrics struct {
	reg        *prometheus.Registry
	joins      *prometheus.CounterVec // outcome: accepted | duplicate | rejected
	admitted   prometheus.Counter
	completed  *prometheus.CounterVec // result: SUCCESS | FULL | FAILED
	depth      prometheus.Gauge
	inflight   prometheus.Gauge
	wait       prometheus.Histogram // arrival -> admission
	total      prometheus.Histogram // arrival -> final answer
	drift      prometheus.Histogram // |admit_seq - arrival_seq|
	invLatency prometheus.Histogram
	invCalls   *prometheus.CounterVec // status: SUCCESS | FULL | RETRY | error
	retries    prometheus.Counter
}

func newMetrics(mode string) *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	f := promauto.With(prometheus.WrapRegistererWith(prometheus.Labels{"mode": mode}, reg))
	latency := prometheus.ExponentialBucketsRange(0.001, 300, 24)
	return &Metrics{
		reg: reg,
		joins: f.NewCounterVec(prometheus.CounterOpts{
			Name: "wr_joins_total", Help: "POST /join calls by outcome.",
		}, []string{"outcome"}),
		admitted: f.NewCounter(prometheus.CounterOpts{
			Name: "wr_admitted_total", Help: "Requests admitted from the waiting room.",
		}),
		completed: f.NewCounterVec(prometheus.CounterOpts{
			Name: "wr_completed_total", Help: "Requests finished, by final result.",
		}, []string{"result"}),
		depth: f.NewGauge(prometheus.GaugeOpts{
			Name: "wr_queue_depth", Help: "Waiting requests (global mode: whole shared queue; local: this node).",
		}),
		inflight: f.NewGauge(prometheus.GaugeOpts{
			Name: "wr_inflight", Help: "Admitted requests currently being sent to the inventory.",
		}),
		wait: f.NewHistogram(prometheus.HistogramOpts{
			Name: "wr_wait_seconds", Help: "Time from arrival to admission.", Buckets: latency,
		}),
		total: f.NewHistogram(prometheus.HistogramOpts{
			Name: "wr_total_seconds", Help: "Time from arrival to final result.", Buckets: latency,
		}),
		drift: f.NewHistogram(prometheus.HistogramOpts{
			Name:    "wr_fairness_drift",
			Help:    "Absolute difference between admission position and arrival position.",
			Buckets: []float64{0, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000},
		}),
		invLatency: f.NewHistogram(prometheus.HistogramOpts{
			Name: "wr_inventory_latency_seconds", Help: "Latency of one POST /register call.",
			Buckets: prometheus.ExponentialBucketsRange(0.0005, 5, 18),
		}),
		invCalls: f.NewCounterVec(prometheus.CounterOpts{
			Name: "wr_inventory_calls_total", Help: "POST /register calls by returned status.",
		}, []string{"status"}),
		retries: f.NewCounter(prometheus.CounterOpts{
			Name: "wr_inventory_retries_total", Help: "Resends of a request after RETRY or an error.",
		}),
	}
}
