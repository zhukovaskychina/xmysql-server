package engine

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
)

func TestBuildMillionFixture(t *testing.T) {
	dir := os.Getenv("XMYSQL_MILLION_FIXTURE")
	if dir == "" {
		t.Skip("set XMYSQL_MILLION_FIXTURE to a new directory")
	}
	n := 1_000_000
	if v := os.Getenv("MILLION_ROWS"); v != "" {
		var err error
		n, err = strconv.Atoi(v)
		require.NoError(t, err)
		require.Contains(t, []int{1_000_000, 10_000_000}, n)
	}
	require.NoError(t, os.Mkdir(dir, 0700))
	e := newTestStorageIntegratedExecutor(t, dir)
	s := newTestMySQLSession()
	mustExecSessionSQL(t, e, s, "", "create database million")
	mustExecSessionSQL(t, e, s, "million", "create table accounts(id int primary key,n int)")
	mustExecSessionSQL(t, e, s, "million", fmt.Sprintf("insert into accounts values(%d,0)", n))
	ctx := context.Background()
	tree, err := e.GetStorageManager().GetTableStorageManager().CreateBTreeManagerForTable(ctx, "million", "accounts")
	require.NoError(t, err)
	a := tree.(*manager.EnhancedBTreeAdapter)
	meta, err := (&SelectExecutor{}).loadTableMetaFromFrm(dir, "million", "accounts")
	require.NoError(t, err)
	start := time.Now()
	batch := make([]manager.IndexRecord, 0, 1024)
	for i := n + 1; i < 2*n; i++ {
		value, err := EncodeClusteredRecord(&InsertRowData{ColumnValues: map[string]any{"id": int64(i), "n": int64(0)}}, meta)
		if err != nil {
			t.Fatal(err)
		}
		batch = append(batch, manager.IndexRecord{Key: []byte(strconv.Itoa(i)), Value: value})
		if len(batch) == cap(batch) || i == 2*n-1 {
			require.NoError(t, a.AppendSortedBase(ctx, batch))
			batch = batch[:0]
			if (i-n)%65536 == 0 || i == 2*n-1 {
				t.Log(i-n+1, time.Since(start))
			}
		}
	}
	require.NoError(t, a.CheckConsistency(ctx))
}
