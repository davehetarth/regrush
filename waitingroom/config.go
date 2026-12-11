package main

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config holds every tunable of a waiting-room node. Each flag can also be set
// through the WR_* environment variable named in its default, which is how
// docker-compose configures the nodes.
type Config struct {
	Port             int
	Mode             string // "global" (shared Redis FIFO) or "local" (per-node queue)
	RedisAddr        string
	InventoryURL     string
	NodeID           string
	AdmitRate        float64 // admissions per second for THIS node; 0 = unlimited
	MaxInflight      int     // concurrent /register calls per node
	MaxQueue         int64   // max queued requests (global: whole queue, local: this node); 0 = unbounded
	MaxAttempts      int     // /register attempts per request before giving up (RETRY / errors)
	RetryBase        time.Duration
	RetryMax         time.Duration
	InventoryTimeout time.Duration
	WaitTimeout      time.Duration // how long POST /join?wait=1 holds the connection
	ResultsDir       string
	Run              string // initial run label; POST /admin/reset?run=... switches it
	ReqTTL           time.Duration
}

func loadConfig() Config {
	host, _ := os.Hostname()
	var c Config
	flag.IntVar(&c.Port, "port", envInt("WR_PORT", 8090), "HTTP port (WR_PORT)")
	flag.StringVar(&c.Mode, "mode", envStr("WR_MODE", "global"), "admission mode: global | local (WR_MODE)")
	flag.StringVar(&c.RedisAddr, "redis", envStr("WR_REDIS", "localhost:6379"), "Redis address (WR_REDIS)")
	flag.StringVar(&c.InventoryURL, "inventory", envStr("WR_INVENTORY", "http://localhost:8081"), "inventory router base URL (WR_INVENTORY)")
	flag.StringVar(&c.NodeID, "node-id", envStr("WR_NODE_ID", host), "node name used in logs and metrics (WR_NODE_ID)")
	flag.Float64Var(&c.AdmitRate, "admit-rate", envFloat("WR_ADMIT_RATE", 0), "admissions/sec for this node, 0 = unlimited (WR_ADMIT_RATE)")
	flag.IntVar(&c.MaxInflight, "max-inflight", envInt("WR_MAX_INFLIGHT", 64), "max concurrent /register calls per node (WR_MAX_INFLIGHT)")
	flag.Int64Var(&c.MaxQueue, "max-queue", int64(envInt("WR_MAX_QUEUE", 100000)), "max queued requests, 0 = unbounded (WR_MAX_QUEUE)")
	flag.IntVar(&c.MaxAttempts, "max-attempts", envInt("WR_MAX_ATTEMPTS", 12), "max /register attempts per request; 12 with the default backoff rides out ~6s of RETRY (WR_MAX_ATTEMPTS)")
	flag.DurationVar(&c.RetryBase, "retry-base", envDur("WR_RETRY_BASE", 50*time.Millisecond), "first retry backoff (WR_RETRY_BASE)")
	flag.DurationVar(&c.RetryMax, "retry-max", envDur("WR_RETRY_MAX", time.Second), "max retry backoff (WR_RETRY_MAX)")
	flag.DurationVar(&c.InventoryTimeout, "inventory-timeout", envDur("WR_INVENTORY_TIMEOUT", 2*time.Second), "per-call /register timeout (WR_INVENTORY_TIMEOUT)")
	flag.DurationVar(&c.WaitTimeout, "wait-timeout", envDur("WR_WAIT_TIMEOUT", 60*time.Second), "max hold for POST /join?wait=1 (WR_WAIT_TIMEOUT)")
	flag.StringVar(&c.ResultsDir, "results-dir", envStr("WR_RESULTS_DIR", "./results"), "where per-request CSV logs go (WR_RESULTS_DIR)")
	flag.StringVar(&c.Run, "run", envStr("WR_RUN", "default"), "initial run label (WR_RUN)")
	flag.DurationVar(&c.ReqTTL, "req-ttl", envDur("WR_REQ_TTL", 2*time.Hour), "how long request state stays in Redis (WR_REQ_TTL)")
	flag.Parse()

	if c.Mode != "global" && c.Mode != "local" {
		fmt.Fprintf(os.Stderr, "invalid -mode %q (want global or local)\n", c.Mode)
		os.Exit(2)
	}
	if c.MaxInflight < 1 {
		c.MaxInflight = 1
	}
	if c.MaxAttempts < 1 {
		c.MaxAttempts = 1
	}
	if !validRun(c.Run) {
		fmt.Fprintf(os.Stderr, "invalid -run %q (letters, digits, . _ - only)\n", c.Run)
		os.Exit(2)
	}
	return c
}

func envStr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

func envFloat(k string, def float64) float64 {
	if v, err := strconv.ParseFloat(os.Getenv(k), 64); err == nil {
		return v
	}
	return def
}

func envDur(k string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

func validRun(s string) bool {
	if s == "" || len(s) > 100 {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
		default:
			return false
		}
	}
	return s != "." && s != ".."
}
