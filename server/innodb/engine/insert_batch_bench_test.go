package engine

import (
	"strings"
	"testing"

	"github.com/zhukovaskychina/xmysql-server/server/conf"
)

// One engine, one session, 100 generated primary keys per statement.
// Excludes startup and DDL. Includes SQL parsing, validation and persistence.
func BenchmarkSQLAutoIncrementBatch100(b *testing.B) {
	dir := b.TempDir()
	e := NewXMySQLEngine(&conf.Cfg{DataDir: dir, InnodbDataDir: dir, InnodbBufferPoolSize: 16 << 20, InnodbPageSize: 16384})
	b.Cleanup(func() { _ = e.Close() })
	s := newTestMySQLSession()
	run := func(db, query string) {
		if err := (<-e.ExecuteQuery(s, query, db)).Err; err != nil {
			b.Fatal(err)
		}
	}
	run("", "CREATE DATABASE app")
	run("app", "CREATE TABLE users(id BIGINT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(30))")
	query := "INSERT INTO users(name) VALUES " + strings.Repeat("('row'),", 99) + "('row')"
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		run("app", query)
	}
	b.StopTimer()
	b.ReportMetric(float64(b.N*100)/b.Elapsed().Seconds(), "rows/s")
}
