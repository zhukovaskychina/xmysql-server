// Command lockbench exercises a private XMySQL instance over TCP. It only
// creates fresh databases, and never truncates or drops existing objects.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"
)

var (
	port       = flag.Int("port", 18467, "loopback port")
	clients    = flag.String("clients", "1,8,16,32", "concurrent connections")
	count      = flag.Int("ops", 160, "transactions per case (rounded up to a multiple of clients)")
	size       = flag.Int("rows", 64, "persistent rows per key type")
	state      = flag.String("state", "expected.json", "expected database contents for restart verification")
	verifyOnly = flag.Bool("verify", false, "verify state after restart without writing")
)

type table struct {
	Name     string
	Expected []int
}
type stateFile struct {
	DB     string
	Tables []*table
}
type report struct {
	Table, Workload                                                         string
	Clients, Attempts, Success, Rollbacks, Deadlocks, Timeouts, OtherErrors int
	Seconds, TPS, P50ms, P95ms, P99ms                                       float64
	Verified                                                                bool
	FirstError                                                              string
}

func (t *table) fields() string {
	switch t.Name {
	case "strpk":
		return "k varchar(32) primary key,n int"
	case "mixedpk":
		return "tenant int,k varchar(32),n int,primary key(tenant,k)"
	default:
		return "tenant int,k int,n int,primary key(tenant,k)"
	}
}
func (t *table) key(i int) string {
	if t.Name == "intpk" {
		return strconv.Itoa(i)
	}
	return fmt.Sprintf("user%06d", i)
}
func (t *table) literal(i int) string {
	if t.Name == "intpk" {
		return t.key(i)
	}
	return "'" + t.key(i) + "'"
}
func (t *table) values(i int) string {
	if t.Name == "strpk" {
		return "(" + t.literal(i) + ",0)"
	}
	return "(7," + t.literal(i) + ",0)"
}
func (t *table) where(i int) string {
	if t.Name == "strpk" {
		return "k=" + t.literal(i)
	}
	return "tenant=7 and k=" + t.literal(i)
}
func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func (t *table) seed(db *sql.DB) {
	_, err := db.Exec("create table " + t.Name + "(" + t.fields() + ")")
	check(err)
	for start := 0; start < len(t.Expected); start += 16 {
		var rows []string
		for i := start; i < min(start+16, len(t.Expected)); i++ {
			rows = append(rows, t.values(i))
		}
		_, err = db.Exec("insert into " + t.Name + " values" + strings.Join(rows, ","))
		check(err)
	}
}

func (t *table) verify(db *sql.DB) error {
	want := map[string]int{}
	for i, n := range t.Expected {
		want[t.key(i)] = n
	}
	rows, err := db.Query("select k,n from " + t.Name)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var k string
		var n int
		if err = rows.Scan(&k, &n); err != nil {
			return err
		}
		v, ok := want[k]
		if !ok || v != n {
			return fmt.Errorf("%s key %q got %d expected %d present=%v", t.Name, k, n, v, ok)
		}
		delete(want, k)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if len(want) > 0 {
		return fmt.Errorf("%s missing %d rows", t.Name, len(want))
	}
	return nil
}

type sample struct {
	elapsed          time.Duration
	key              int
	commit, rollback bool
	err              error
}

// Each worker owns a session. Explicit BEGIN/COMMIT also measures the
// protocol round trips. There are no retries or client-side key locks.
func (t *table) one(conn *sql.Conn, kind string, id int, rollback bool) (err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	where := t.where(id)
	exec := func(q string) error { _, e := conn.ExecContext(ctx, q); return e }
	read := func(suffix string) error {
		var k string
		var n int
		if e := conn.QueryRowContext(ctx, "select k,n from "+t.Name+" where "+where+suffix).Scan(&k, &n); e != nil {
			return e
		}
		if k != t.key(id) || n < 0 {
			return fmt.Errorf("unexpected row %s %d", k, n)
		}
		return nil
	}
	if kind == "read" {
		return read("")
	}
	if err = exec("begin"); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_, _ = conn.ExecContext(context.Background(), "rollback")
		}
	}()
	if kind == "churn" {
		if err = exec("insert into " + t.Name + " values" + t.values(id)); err != nil {
			return err
		}
		if err = read(""); err != nil {
			return err
		}
		if err = exec("delete from " + t.Name + " where " + where); err != nil {
			return err
		}
	} else {
		if kind == "locked" {
			if err = read(" for update"); err != nil {
				return err
			}
		}
		if err = exec("update " + t.Name + " set n=n+1 where " + where); err != nil {
			return err
		}
	}
	if rollback {
		return exec("rollback")
	}
	return exec("commit")
}

func (t *table) run(db *sql.DB, kind string, c int) report {
	per := (*count + c - 1) / c
	r := report{Table: t.Name, Workload: kind, Clients: c, Attempts: c * per}
	start := make(chan struct{})
	var wg sync.WaitGroup
	work := make([]sample, r.Attempts)
	for worker := range c {
		conn, err := db.Conn(context.Background())
		check(err)
		defer conn.Close()
		_, err = conn.ExecContext(context.Background(), "set session innodb_lock_wait_timeout=10")
		check(err)
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := range per {
				idx := j*c + worker
				id := idx % len(t.Expected)
				op := kind
				rollback := false
				switch kind {
				case "mixed":
					v := (j + worker) % 10
					if v < 6 {
						op = "read"
					} else {
						rollback = v == 9
					}
				case "hot":
					id = 0
				case "churn":
					id = len(t.Expected) + idx
				}
				now := time.Now()
				err := t.one(conn, op, id, rollback)
				work[idx] = sample{time.Since(now), id, op != "read" && op != "churn" && !rollback, rollback, err}
			}
		}()
	}
	begin := time.Now()
	close(start)
	wg.Wait()
	r.Seconds = time.Since(begin).Seconds()
	times := make([]time.Duration, 0, len(work))
	for _, s := range work {
		times = append(times, s.elapsed)
		if s.err != nil {
			if r.FirstError == "" {
				r.FirstError = s.err.Error()
			}
			msg := strings.ToLower(s.err.Error())
			switch {
			case strings.Contains(msg, "deadlock"):
				r.Deadlocks++
			case strings.Contains(msg, "timeout") || errors.Is(s.err, context.DeadlineExceeded):
				r.Timeouts++
			default:
				r.OtherErrors++
			}
			continue
		}
		r.Success++
		if s.commit {
			t.Expected[s.key]++
		}
		if s.rollback {
			r.Rollbacks++
		}
	}
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	pct := func(p int) float64 { return float64(times[(len(times)*p+99)/100-1]) / 1e6 }
	r.P50ms, r.P95ms, r.P99ms = pct(50), pct(95), pct(99)
	r.TPS = float64(r.Success) / r.Seconds
	return r
}

func main() {
	flag.Parse()
	if *count < 1 || *size < 1 || *port < 1 || *port > 65535 {
		log.Fatal("invalid size, ops or port")
	}
	cfg := mysql.NewConfig()
	cfg.User = "root"
	cfg.Passwd = os.Getenv("XMYSQL_JDBC_PASSWORD")
	cfg.Net = "tcp"
	cfg.Addr = fmt.Sprintf("127.0.0.1:%d", *port)
	cfg.Timeout = 4 * time.Second
	cfg.ReadTimeout = 35 * time.Second
	cfg.WriteTimeout = 10 * time.Second
	open := func() *sql.DB {
		connector, err := mysql.NewConnector(cfg)
		check(err)
		db := sql.OpenDB(connector)
		db.SetMaxIdleConns(128)
		check(db.Ping())
		return db
	}
	if *million {
		cfg.DBName = "million"
		cfg.ReadTimeout = 120 * time.Second
		db := open()
		defer db.Close()
		runMillion(db)
		return
	}
	var s stateFile
	if *verifyOnly {
		data, err := os.ReadFile(*state)
		check(err)
		check(json.Unmarshal(data, &s))
		if len(s.Tables) != 3 {
			log.Fatal("incomplete state")
		}
	} else {
		s.DB = fmt.Sprintf("lockbench_%d", time.Now().UnixNano())
		setup := open()
		_, err := setup.Exec("create database " + s.DB)
		check(err)
		check(setup.Close())
	}
	cfg.DBName = s.DB
	db := open()
	defer db.Close()
	if *verifyOnly {
		for _, t := range s.Tables {
			check(t.verify(db))
		}
		fmt.Println("restart verification passed")
		return
	}
	var levels []int
	for _, token := range strings.Split(*clients, ",") {
		c, err := strconv.Atoi(token)
		check(err)
		if c < 1 || c > *size {
			log.Fatal("clients must be between 1 and rows")
		}
		levels = append(levels, c)
	}
	enc := json.NewEncoder(os.Stdout)
	failed := false
	for _, name := range []string{"strpk", "mixedpk", "intpk"} {
		t := &table{Name: name, Expected: make([]int, *size)}
		s.Tables = append(s.Tables, t)
		t.seed(db)
		check(t.verify(db))
		for _, level := range levels {
			for _, kind := range []string{"read", "mixed", "locked", "hot", "churn"} {
				r := t.run(db, kind, level)
				err := t.verify(db)
				r.Verified = err == nil
				check(enc.Encode(r))
				check(err)
				failed = failed || r.Attempts != r.Success
			}
		}
	}
	raw, err := json.Marshal(s)
	check(err)
	check(os.WriteFile(*state, raw, 0600))
	if failed {
		log.Fatal("workload had errors")
	}
}
