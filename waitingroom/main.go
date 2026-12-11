// Command waiting-room is RegRush's virtual waiting room and admission
// control: it queues registration requests, admits them at a controlled rate
// and forwards them to the seat inventory (POST /register).
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

func main() {
	cfg := loadConfig()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr, PoolSize: 256})
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		log.Fatalf("redis %s: %v", cfg.RedisAddr, err)
	}
	cancel()

	store := &Store{rdb: rdb, ttl: cfg.ReqTTL}
	var q Queue
	if cfg.Mode == "global" {
		q = &globalQueue{s: store, cfg: cfg, idle: 2 * time.Millisecond}
	} else {
		q = newLocalQueue(store, cfg)
	}
	m := newMetrics(cfg.Mode)
	rl, err := openReqLog(cfg.ResultsDir, cfg.NodeID, cfg.Run)
	if err != nil {
		log.Fatalf("request log: %v", err)
	}
	defer rl.Close()

	wr := newWaitingRoom(cfg, store, q, m, rl)
	go wr.listen(ctx)
	go wr.reportDepth(ctx)
	dispatchCtx, stopDispatch := context.WithCancel(ctx)
	go wr.dispatch(dispatchCtx)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /join", wr.handleJoin)
	mux.HandleFunc("GET /status/{id}", wr.handleStatus)
	mux.HandleFunc("POST /admin/reset", wr.handleReset)
	mux.HandleFunc("GET /admin/stats", wr.handleStats)
	mux.HandleFunc("GET /healthz", func(rw http.ResponseWriter, _ *http.Request) { rw.Write([]byte("ok\n")) })
	mux.Handle("GET /metrics", promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{}))

	srv := &http.Server{Addr: ":" + strconv.Itoa(cfg.Port), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Printf("waiting-room node=%s mode=%s port=%d inventory=%s admit-rate=%g/s max-inflight=%d",
			cfg.NodeID, cfg.Mode, cfg.Port, cfg.InventoryURL, cfg.AdmitRate, cfg.MaxInflight)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()

	<-ctx.Done()
	log.Print("shutting down")
	stopDispatch()
	shutCtx, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel2()
	_ = srv.Shutdown(shutCtx)
	if err := wr.drain(10 * time.Second); err != nil {
		log.Print(err)
	}
	if n := q.Depth(context.Background()); cfg.Mode == "local" && n > 0 {
		log.Printf("%d queued requests on this node were dropped (local mode keeps them in memory)", n)
	}
}
