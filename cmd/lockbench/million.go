package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var million = flag.Bool("million", false, "use preloaded million.accounts")
var runFor = flag.Duration("duration", 0, "sustained time per case, overrides -ops")
var workloads = flag.String("workloads", "read,mixed,locked,hot", "million-row workloads")

var millionRows = 1_000_000

func init() {
	flag.IntVar(&millionRows, "million-rows", millionRows, "preloaded rows (1000000 or 10000000)")
}

// Scan every key and counter, including untouched rows, outside timed work.
func verifyMillion(db *sql.DB, expected map[int]int) error {
	seen := make([]bool, millionRows)
	const chunk = 50000
	for lo := millionRows; lo < 2*millionRows; lo += chunk {
		hi := min(lo+chunk, 2*millionRows)
		if err := verifyChunk(db, expected, seen, lo, hi); err != nil {
			return err
		}
	}
	fmt.Fprintf(os.Stderr, "verified %d distinct keys and counters\n", millionRows)
	return nil
}

func verifyChunk(db *sql.DB, expected map[int]int, seen []bool, lo, hi int) error {
	rows, err := db.Query(fmt.Sprintf("select id,n from accounts where id >= %d and id <= %d", lo, hi-1))
	if err != nil {
		return err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var id, v int
		if err := rows.Scan(&id, &v); err != nil {
			return err
		}
		if id < lo || id >= hi || seen[id-millionRows] || v != expected[id] {
			return fmt.Errorf("unexpected/duplicate id %d counter %d want %d", id, v, expected[id])
		}
		seen[id-millionRows] = true
		n++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if n != hi-lo {
		return fmt.Errorf("range [%d,%d): got %d rows", lo, hi, n)
	}
	return nil
}

type timedOp struct {
	duration, commit time.Duration
	kind             string
	id               int
	write, rollback  bool
	err              error
}

// Statements belong to the worker connection. Prepare and close are outside timing.
type millionStmts struct{ read, locked, write *sql.Stmt }

var usePrepared = flag.Bool("prepared", false, "use MySQL binary protocol for point reads and writes")

func millionOp(c *sql.Conn, prepared *millionStmts, kind string, idx int) (s timedOp) {
	if kind == "soak" {
		kind = soakOperation(idx)
	}
	s.kind = kind
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	s.id = millionRows + (idx*7919+37)%millionRows
	if kind == "hot" {
		s.id = millionRows
	}
	s.write = kind != "read" && (kind != "mixed" || idx%10 >= 6)
	s.rollback = kind == "rollback" || kind == "mixed" && idx%10 == 9
	where := " where id=" + strconv.Itoa(s.id)
	start := time.Now()
	defer func() { s.duration = time.Since(start) }()
	exec := func(q string) error { _, err := c.ExecContext(ctx, q); return err }
	if s.write {
		if s.err = exec("begin"); s.err != nil {
			return
		}
		defer func() {
			if s.err != nil {
				_, _ = c.ExecContext(ctx, "rollback")
			}
		}()
	}
	if !s.write || kind == "locked" {
		q := "select id,n from accounts" + where
		if s.write {
			q += " for update"
		}
		var id, v int
		if prepared != nil {
			stmt := prepared.read
			if s.write {
				stmt = prepared.locked
			}
			s.err = stmt.QueryRowContext(ctx, s.id).Scan(&id, &v)
		} else {
			s.err = c.QueryRowContext(ctx, q).Scan(&id, &v)
		}
		if s.err != nil {
			return
		}
		if id != s.id || v < 0 {
			s.err = fmt.Errorf("bad id %d or counter %d", id, v)
			return
		}
	}
	if !s.write {
		return
	}
	if prepared != nil {
		_, s.err = prepared.write.ExecContext(ctx, s.id)
	} else {
		s.err = exec("update accounts set n=n+1" + where)
	}
	if s.err != nil {
		return
	}
	if s.rollback {
		s.err = exec("rollback")
		return
	}
	t := time.Now()
	s.err = exec("commit")
	s.commit = time.Since(t)
	return
}
func pct(d []time.Duration, p int) float64 {
	if len(d) == 0 {
		return 0
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	return float64(d[(len(d)*p+99)/100-1]) / 1e6
}

type millionResult struct {
	report
	KindP99ms                             map[string]float64 `json:",omitempty"`
	KindP50ms                             map[string]float64 `json:",omitempty"`
	KindP95ms                             map[string]float64 `json:",omitempty"`
	ByKind                                map[string]int     `json:",omitempty"`
	MinWorkerOps, MaxWorkerOps            int
	Commits                               int
	CommitP50ms, CommitP95ms, CommitP99ms float64
}

// Interleave hot, locking and ordinary transactions with point reads. Use
// the global request number so a slow worker cannot skew the workload mix.
func soakOperation(i int) string {
	switch i % 20 {
	case 0:
		return "hot"
	case 4, 14:
		return "locked"
	case 8:
		return "rollback"
	case 2, 7, 12, 17:
		return "update"
	default:
		return "read"
	}
}

func measureMillion(db *sql.DB, kind string, clients int, expected map[int]int) millionResult {
	work := make([][]timedOp, clients)
	var next, completed, failures atomic.Int64
	// Only hot operations enter this window. Do not retain all operation
	// latencies a second time just to diagnose tail spikes during a soak.
	var hotMu sync.Mutex
	var hotWindow []time.Duration
	var deadline time.Time
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range clients {
		c, err := db.Conn(context.Background())
		check(err)
		defer c.Close()
		_, err = c.ExecContext(context.Background(), "set session innodb_lock_wait_timeout=30")
		check(err)
		var prepared *millionStmts
		if *usePrepared {
			prepared = &millionStmts{}
			for _, binding := range []struct {
				dst   **sql.Stmt
				query string
			}{
				{&prepared.read, "select id,n from accounts where id=?"},
				{&prepared.locked, "select id,n from accounts where id=? for update"},
				{&prepared.write, "update accounts set n=n+1 where id=?"},
			} {
				stmt, err := c.PrepareContext(context.Background(), binding.query)
				check(err)
				defer stmt.Close()
				*binding.dst = stmt
			}
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			var local []timedOp
			for j := i; ; j += clients {
				if *runFor > 0 {
					if !time.Now().Before(deadline) {
						break
					}
					j = int(next.Add(1) - 1)
				} else if j >= max(*count, clients) {
					break
				}
				op := millionOp(c, prepared, kind, j)
				if op.err != nil && failures.Add(1) == 1 {
					fmt.Fprintf(os.Stderr, "first error: %v\n", op.err)
				}
				local = append(local, op)
				if *runFor > 0 && op.kind == "hot" {
					hotMu.Lock()
					hotWindow = append(hotWindow, op.duration)
					hotMu.Unlock()
				}
				completed.Add(1)
				// Lock timeouts are measured outcomes. Stop a worker only if
				// its dedicated connection is unusable, avoiding an error spin.
				if errors.Is(op.err, sql.ErrConnDone) || errors.Is(op.err, driver.ErrBadConn) {
					break
				}
			}
			work[i] = local
		}()
	}
	begin := time.Now()
	deadline = begin.Add(*runFor)
	done := make(chan struct{})
	if *runFor > 0 {
		fmt.Fprintf(os.Stderr, "start=%s clients=%d duration=%s workload=%s\n", begin.Format(time.RFC3339Nano), clients, *runFor, kind)
		go func() {
			tick := time.NewTicker(time.Minute)
			defer tick.Stop()
			for {
				select {
				case <-done:
					return
				case now := <-tick.C:
					fmt.Fprintf(os.Stderr, "elapsed=%.1f completed=%d errors=%d open=%d\n", now.Sub(begin).Seconds(), completed.Load(), failures.Load(), db.Stats().InUse)
					hotMu.Lock()
					times := hotWindow
					hotWindow = nil
					hotMu.Unlock()
					fmt.Fprintf(os.Stderr, "hot_elapsed=%.1f samples=%d p50_ms=%.3f p99_ms=%.3f\n", now.Sub(begin).Seconds(), len(times), pct(times, 50), pct(times, 99))
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	close(done)
	r := millionResult{report: report{Table: "accounts", Workload: kind, Clients: clients, Attempts: int(completed.Load()), Seconds: time.Since(begin).Seconds()}, ByKind: make(map[string]int), MinWorkerOps: len(work[0])}
	var all, commits []time.Duration
	byKind := make(map[string][]time.Duration)
	for _, worker := range work {
		r.MinWorkerOps = min(r.MinWorkerOps, len(worker))
		r.MaxWorkerOps = max(r.MaxWorkerOps, len(worker))
		for _, s := range worker {
			r.ByKind[s.kind]++
			byKind[s.kind] = append(byKind[s.kind], s.duration)
			all = append(all, s.duration)
			if s.err != nil {
				if r.FirstError == "" {
					r.FirstError = s.err.Error()
				}
				switch msg := strings.ToLower(s.err.Error()); {
				case strings.Contains(msg, "deadlock"):
					r.Deadlocks++
				case strings.Contains(msg, "timeout") || strings.Contains(msg, "deadline"):
					r.Timeouts++
				default:
					r.OtherErrors++
				}
				continue
			}
			r.Success++
			if s.rollback {
				r.Rollbacks++
			} else if s.write {
				commits = append(commits, s.commit)
				expected[s.id]++
			}
		}
	}
	r.Commits = len(commits)
	r.KindP50ms, r.KindP95ms, r.KindP99ms = map[string]float64{}, map[string]float64{}, map[string]float64{}
	for kind, d := range byKind {
		r.KindP50ms[kind], r.KindP95ms[kind], r.KindP99ms[kind] = pct(d, 50), pct(d, 95), pct(d, 99)
	}
	r.TPS = float64(r.Success) / r.Seconds
	r.P50ms, r.P95ms, r.P99ms = pct(all, 50), pct(all, 95), pct(all, 99)
	r.CommitP50ms, r.CommitP95ms, r.CommitP99ms = pct(commits, 50), pct(commits, 95), pct(commits, 99)
	return r
}
func runMillion(db *sql.DB) {
	if millionRows != 1_000_000 && millionRows != 10_000_000 {
		check(fmt.Errorf("invalid fixture size %d", millionRows))
	}
	if *runFor < 0 {
		check(fmt.Errorf("invalid duration"))
	}
	expected := map[int]int{}
	if *verifyOnly {
		raw, err := os.ReadFile(*state)
		check(err)
		check(json.Unmarshal(raw, &expected))
		check(verifyMillion(db, expected))
		fmt.Println("restart verification passed")
		return
	}
	check(verifyMillion(db, expected))
	var results []millionResult
	for _, level := range strings.Split(*clients, ",") {
		c, err := strconv.Atoi(level)
		check(err)
		if c < 1 || c > 512 {
			check(fmt.Errorf("invalid concurrency %d", c))
		}
		for _, kind := range strings.Split(*workloads, ",") {
			switch kind {
			case "read", "mixed", "locked", "hot", "soak":
			default:
				check(fmt.Errorf("invalid workload %q", kind))
			}
			r := measureMillion(db, kind, c, expected)
			fmt.Fprintf(os.Stderr, "%d %s %d/%d %.1f TPS %s\n", c, kind, r.Success, r.Attempts, r.TPS, r.FirstError)
			results = append(results, r)
		}
	}
	raw, err := json.Marshal(expected)
	check(err)
	check(os.WriteFile(*state, raw, 0600))
	err = verifyMillion(db, expected)
	enc := json.NewEncoder(os.Stdout)
	failed := false
	for _, r := range results {
		r.Verified = err == nil
		check(enc.Encode(r))
		failed = failed || r.Success != r.Attempts || r.MinWorkerOps == 0 || r.Seconds < runFor.Seconds()
	}
	check(err)
	if failed {
		check(fmt.Errorf("workload errors"))
	}
}
