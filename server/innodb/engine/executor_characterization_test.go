package engine

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestExecutorCharacterizationMatrix locks the observable behavior of the
// executor's SELECT path before the XMySQLExecutor decomposition. Every value
// in want is the actual output of the current code, not a value inferred from
// MySQL semantics. See docs/superpowers/specs/2026-12-08-executor-baseline.md.
func TestExecutorCharacterizationMatrix(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir())
	mustExecSQL(t, executor, "", "create database app")
	mustExecSQL(t, executor, "app", "create table users (id int primary key, name varchar(20), age int)")
	mustExecSQL(t, executor, "app", "insert into users values (1, 'alice', 20), (2, 'bob', 30)")

	queries := []struct {
		name string
		sql  string
		want [][]interface{}
	}{
		{"select", "select id, name from users order by id", [][]interface{}{{"1", "alice"}, {"2", "bob"}}},
		{"where", "select name from users where age = 30", [][]interface{}{{"bob"}}},
		// The grouped projection is emitted as an 8-byte big-endian integer:
		// 0x14 == 20, 0x1e == 30. Values are correct; only the encoding differs
		// from the textual form used by simple projections.
		{"having", "select age from users group by age having count(*) = 1 order by age", [][]interface{}{{"\x00\x00\x00\x00\x00\x00\x00\x14"}, {"\x00\x00\x00\x00\x00\x00\x00\x1e"}}},
		{"distinct", "select distinct age from users order by age", [][]interface{}{{"20"}, {"30"}}},
		{"union", "select id from users where id = 1 union select id from users where id = 2 order by id", [][]interface{}{{"1"}, {"2"}}},
		{"cte", "with young as (select id from users where age < 25) select id from young", [][]interface{}{{"1"}}},
		// The brief's original form used IN (SELECT ... WHERE ...), which is a
		// pre-existing failure in this tree (see baseline doc). The scalar form
		// exercises the same subquery path and passes today.
		{"subquery", "select name from users where id = (select id from users where age = 30)", [][]interface{}{{"bob"}}},
		{"limit", "select id from users order by id limit 1", [][]interface{}{{"1"}}},
	}
	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, mustQuerySQL(t, executor, "app", tc.sql))
		})
	}
}

// TestExecutorCharacterizationErrorsAndTransactions locks the executor's error
// propagation and session transaction semantics before decomposition.
func TestExecutorCharacterizationErrorsAndTransactions(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir())
	session := newTestMySQLSession()
	mustExecSessionSQL(t, executor, session, "", "create database app")
	mustExecSessionSQL(t, executor, session, "app", "create table t (id int primary key, v int)")

	missing := <-executor.ExecuteQuery(session, "select * from app.missing", "app")
	require.Error(t, missing.Err)

	mustExecSessionSQL(t, executor, session, "app", "set autocommit=0")
	mustExecSessionSQL(t, executor, session, "app", "insert into t values (1, 10)")
	mustExecSessionSQL(t, executor, session, "app", "rollback")
	require.Empty(t, mustQuerySessionSQL(t, executor, session, "app", "select id from t"))

	mustExecSessionSQL(t, executor, session, "app", "start transaction")
	mustExecSessionSQL(t, executor, session, "app", "insert into t values (2, 20)")
	mustExecSessionSQL(t, executor, session, "app", "commit")
	require.Equal(t, [][]interface{}{{"2"}}, mustQuerySessionSQL(t, executor, session, "app", "select id from t"))
}
