package engine

import (
	"fmt"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestPrimaryProbePlanReuse(t *testing.T) {
	dir := t.TempDir()
	db := newP0SecondaryIndexTestEngine(dir)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	mustExecSQL(t, db, "", "create database app")
	run := func(q string) { mustExecSQL(t, db, "app", q) }
	run("create table t(id int primary key,n int)")
	run("insert into t values(1,11),(2,22)")
	cache := &pointPlanCache{}
	q := func(id int, want string, hit bool) {
		se := newP0SecondaryIndexTestSelectExecutor(t, db, dir)
		se.pointPlans = cache
		got := mustQueryRows(t, se, "app", fmt.Sprintf("select n from t where id=%d", id))
		require.Equal(t, want, fmt.Sprint(got))
		require.Equal(t, hit, se.pointPlanHit)
	}
	q(1, "[[11]]", false)
	q(2, "[[22]]", true)
	run("drop table t")
	run("create table t(id int,n int primary key)")
	run("insert into t values(2,21),(2,22)")
	q(2, "[[21] [22]]", false)
}

func TestPrimaryProbeCacheBounded(t *testing.T) {
	c := &pointPlanCache{}
	for i := range 257 {
		c.put(pointPlanKey{schema: "app", table: fmt.Sprint(i)})
	}
	require.Len(t, c.plans, 256)
	_, ok := c.get(pointPlanKey{schema: "app", table: "0"})
	require.False(t, ok)
	k := pointPlanKey{schema: "app", table: "256"}
	copy, ok := c.get(k)
	require.True(t, ok)
	copy.IndexName = "other"
	copy.Conditions = []string{"wrong=1"}
	next, ok := c.get(k)
	require.True(t, ok)
	require.Equal(t, "PRIMARY", next.IndexName)
	require.Empty(t, next.Conditions)
}

func TestPrimaryProbeNullMetadata(t *testing.T) {
	dir := t.TempDir()
	db := newP0SecondaryIndexTestEngine(dir)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	mustExecSQL(t, db, "", "create database app")
	mustExecSQL(t, db, "app", "create table t(id int primary key,n int)")
	mustExecSQL(t, db, "app", "insert into t values(1,1)")
	se := newP0SecondaryIndexTestSelectExecutor(t, db, dir)
	require.Empty(t, mustQueryRows(t, se, "app", "select id,n from t where id=null"))
	require.Zero(t, se.rowsExamined)
}
