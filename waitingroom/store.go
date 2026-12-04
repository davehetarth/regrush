package main

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Redis layout. Every key is prefixed "wr:" so a reset never touches other
// components that might share the same Redis.
const (
	keyArrival   = "wr:arrival_seq" // global arrival counter: the common entry point for fairness
	keyAdmit     = "wr:admit_seq"   // global admission counter
	keyQueue     = "wr:queue"       // shared FIFO of request ids (global mode only)
	keyReqPrefix = "wr:req:"        // hash per request: state + timestamps
	chanEvents   = "wr:events"      // "<request_id>|<final state>" when a request finishes
	chanControl  = "wr:control"     // "reset|<run>" broadcast to every node
)

func reqKey(id string) string { return keyReqPrefix + id }

// Timestamps come from Redis TIME, so all nodes share one clock (microseconds
// since the epoch, as a decimal string).
const luaNow = `local t = redis.call('TIME')
local now = t[1] .. string.rep('0', 6 - #t[2]) .. t[2]
`

// joinScript stamps an arrival atomically: dedupe on request_id, check queue
// capacity, take the next arrival sequence number, record state, and (global
// mode) append to the shared FIFO, all in one step so seq order == queue order.
// KEYS: arrival counter, queue, request hash
// ARGV: id, student, course, node, ttl_sec, max_queue (0 = none), push (1/0)
// Returns {seq, arrival_us}, {-2, ”} duplicate, {-1, ”} queue full.
var joinScript = redis.NewScript(`
if redis.call('EXISTS', KEYS[3]) == 1 then return {-2, ''} end
local maxq = tonumber(ARGV[6])
if maxq > 0 and redis.call('LLEN', KEYS[2]) >= maxq then return {-1, ''} end
` + luaNow + `
local seq = redis.call('INCR', KEYS[1])
redis.call('HSET', KEYS[3], 'state', 'WAITING', 'student_id', ARGV[2], 'course_id', ARGV[3],
  'node', ARGV[4], 'arrival_seq', seq, 'arrival_ts', now)
redis.call('EXPIRE', KEYS[3], ARGV[5])
if ARGV[7] == '1' then redis.call('RPUSH', KEYS[2], ARGV[1]) end
return {seq, now}
`)

// popScript (global mode) takes the head of the shared FIFO and assigns its
// admission sequence number in the same atomic step.
// KEYS: queue, admit counter.  ARGV: node, request-hash prefix
var popScript = redis.NewScript(`
local id = redis.call('LPOP', KEYS[1])
if not id then return false end
` + luaNow + `
local aseq = redis.call('INCR', KEYS[2])
local k = ARGV[2] .. id
redis.call('HSET', k, 'state', 'ADMITTED', 'admit_seq', aseq, 'admit_ts', now, 'admit_node', ARGV[1])
local f = redis.call('HMGET', k, 'student_id', 'course_id', 'arrival_seq', 'arrival_ts', 'node')
return {id, aseq, now, f[1] or '', f[2] or '', f[3] or '0', f[4] or '0', f[5] or ''}
`)

// admitScript (local mode) assigns the admission sequence number for a request
// the node popped from its own queue.  KEYS: admit counter, request hash.  ARGV: node
var admitScript = redis.NewScript(luaNow + `
local aseq = redis.call('INCR', KEYS[1])
redis.call('HSET', KEYS[2], 'state', 'ADMITTED', 'admit_seq', aseq, 'admit_ts', now, 'admit_node', ARGV[1])
return {aseq, now}
`)

// finishScript records the final state and tells every node (one of them may
// be holding the client's connection).
// KEYS: request hash.  ARGV: state, attempts, events channel, id
var finishScript = redis.NewScript(luaNow + `
redis.call('HSET', KEYS[1], 'state', ARGV[1], 'done_ts', now, 'attempts', ARGV[2])
redis.call('PUBLISH', ARGV[3], ARGV[4] .. '|' .. ARGV[1])
return now
`)

type Store struct {
	rdb *redis.Client
	ttl time.Duration
}

type JoinResult int

const (
	joinOK JoinResult = iota
	joinDuplicate
	joinFull
)

func (s *Store) join(ctx context.Context, t *Ticket, maxQueue int64, push bool) (JoinResult, error) {
	p := "0"
	if push {
		p = "1"
	}
	res, err := joinScript.Run(ctx, s.rdb,
		[]string{keyArrival, keyQueue, reqKey(t.RequestID)},
		t.RequestID, t.StudentID, t.CourseID, t.Node, int(s.ttl.Seconds()), maxQueue, p).Slice()
	if err != nil {
		return 0, err
	}
	switch code := toInt(res[0]); code {
	case -2:
		return joinDuplicate, nil
	case -1:
		return joinFull, nil
	default:
		t.ArrivalSeq = code
		t.ArrivalUS = toInt(res[1])
		return joinOK, nil
	}
}

// popGlobal returns nil, nil when the shared queue is empty.
func (s *Store) popGlobal(ctx context.Context, node string) (*Ticket, error) {
	res, err := popScript.Run(ctx, s.rdb, []string{keyQueue, keyAdmit}, node, keyReqPrefix).Slice()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(res) < 8 {
		return nil, fmt.Errorf("pop: unexpected reply %v", res)
	}
	return &Ticket{
		RequestID:  toStr(res[0]),
		AdmitSeq:   toInt(res[1]),
		AdmitUS:    toInt(res[2]),
		StudentID:  toStr(res[3]),
		CourseID:   toStr(res[4]),
		ArrivalSeq: toInt(res[5]),
		ArrivalUS:  toInt(res[6]),
		Node:       toStr(res[7]),
		AdmitNode:  node,
	}, nil
}

func (s *Store) admitLocal(ctx context.Context, t *Ticket, node string) error {
	res, err := admitScript.Run(ctx, s.rdb, []string{keyAdmit, reqKey(t.RequestID)}, node).Slice()
	if err != nil {
		return err
	}
	t.AdmitSeq = toInt(res[0])
	t.AdmitUS = toInt(res[1])
	t.AdmitNode = node
	return nil
}

func (s *Store) finish(ctx context.Context, t *Ticket, state string, attempts int) (int64, error) {
	v, err := finishScript.Run(ctx, s.rdb, []string{reqKey(t.RequestID)},
		state, attempts, chanEvents, t.RequestID).Result()
	if err != nil {
		return 0, err
	}
	return toInt(v), nil
}

func (s *Store) get(ctx context.Context, id string) (map[string]string, error) {
	return s.rdb.HGetAll(ctx, reqKey(id)).Result()
}

func (s *Store) admittedCount(ctx context.Context) int64 {
	n, err := s.rdb.Get(ctx, keyAdmit).Int64()
	if err != nil {
		return 0
	}
	return n
}

func (s *Store) queueLen(ctx context.Context) int64 {
	n, _ := s.rdb.LLen(ctx, keyQueue).Result()
	return n
}

// reset wipes all waiting-room state and tells every node to start a new run.
func (s *Store) reset(ctx context.Context, run string) (int, error) {
	deleted := 0
	var cursor uint64
	for {
		keys, next, err := s.rdb.Scan(ctx, cursor, keyReqPrefix+"*", 1000).Result()
		if err != nil {
			return deleted, err
		}
		if len(keys) > 0 {
			n, err := s.rdb.Unlink(ctx, keys...).Result()
			if err != nil {
				return deleted, err
			}
			deleted += int(n)
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
	if err := s.rdb.Del(ctx, keyArrival, keyAdmit, keyQueue).Err(); err != nil {
		return deleted, err
	}
	return deleted, s.rdb.Publish(ctx, chanControl, "reset|"+run).Err()
}

func toInt(v interface{}) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	}
	return 0
}

func toStr(v interface{}) string {
	switch x := v.(type) {
	case string:
		return x
	case int64:
		return strconv.FormatInt(x, 10)
	}
	return ""
}
