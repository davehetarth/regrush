#!/usr/bin/env bash
# Start one shard with 3 Raft replicas plus the router, all on localhost.
#   ./scripts/raft-cluster.sh start [timeout]   (nodes timeout default 500ms before hearing nothing from leader and starting an election)
#   ./scripts/raft-cluster.sh status            who is leader
#   ./scripts/raft-cluster.sh kill-leader       kill -9 the current leader
#   ./scripts/raft-cluster.sh restart <n0|n1|n2>
#   ./scripts/raft-cluster.sh stop
cd "$(dirname "$0")/.." || exit 1
DIR=.cluster; mkdir -p $DIR
PEERS="n0=127.0.0.1:9100,n1=127.0.0.1:9101,n2=127.0.0.1:9102"
HTTP_PORT=(8082 8083 8084)
CAPACITY=${CAPACITY:-1000000}
COURSES=${COURSES:-10}

node_start() { # $1 = index, $2 = timeout
  go build -o $DIR/inventory . || exit 1
  $DIR/inventory -shard-id=0 -num-shards=1 -courses=$COURSES -capacity=$CAPACITY \
    -port=${HTTP_PORT[$1]} -raft-id=n$1 -raft-addr=127.0.0.1:910$1 -raft-peers=$PEERS \
    -raft-timeout=${2:-500ms} >> $DIR/n$1.log 2>&1 &
  echo $! > $DIR/n$1.pid
}

leader_index() {
  for i in 0 1 2; do
    if curl -s --max-time 1 localhost:${HTTP_PORT[$i]}/raft/status 2>/dev/null | grep -q '"state":"Leader"'; then echo $i; return; fi
  done
}

case "$1" in
  start)
    rm -f $DIR/*.log
    for i in 0 1 2; do node_start $i "$2"; done
    $DIR/inventory -mode=router -port=8081 \
      -shard-urls="http://localhost:8082|http://localhost:8083|http://localhost:8084" >> $DIR/router.log 2>&1 &
    echo $! > $DIR/router.pid
    sleep 2; echo "leader: n$(leader_index)"; echo "router on :8081, logs in $(pwd)/$DIR" ;;
  status)
    for i in 0 1 2; do echo -n "n$i: "; curl -s --max-time 1 localhost:${HTTP_PORT[$i]}/raft/status | python3 -c 'import sys,json; d=json.load(sys.stdin); print(d["state"], "term", d["term"])' 2>/dev/null || echo down; done ;;
  kill-leader)
    L=$(leader_index); [ -z "$L" ] && { echo "no leader"; exit 1; }
    echo "$(python3 -c 'import time; print(f"{time.time():.3f}")') killing leader n$L (pid $(cat $DIR/n$L.pid))"
    kill -9 "$(cat $DIR/n$L.pid)" ;;
  restart) node_start "${2#n}" "$3"; echo "restarted $2" ;;
  stop)
    for f in $DIR/*.pid; do kill "$(cat $f)" 2>/dev/null; done; rm -f $DIR/*.pid ;;
  *) sed -n 2,8p "$0" ;;
esac
