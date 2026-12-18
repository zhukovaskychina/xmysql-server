package engine

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
)

func TestAutoIncrementBatchDetectsMixedDuplicateBeforeWriting(t *testing.T) {
	dir := t.TempDir()
	e := newTestStorageIntegratedExecutor(t, dir)
	s := newTestMySQLSession()
	mustExecSessionSQL(t, e, s, "", "create database app")
	mustExecSessionSQL(t, e, s, "app", "create table users(id bigint primary key auto_increment, name varchar(30))")
	err := execSessionSQLErr(e, s, "app", "insert into users(id,name) values (NULL,'a'), (1,'b')")
	require.ErrorContains(t, err, "Duplicate entry")
	require.Empty(t, mustQuerySessionSQL(t, e, s, "app", "select id from users"))
}

func TestAutoIncrementBatchFollowsExplicitValues(t *testing.T) {
	dir := t.TempDir()
	e := newTestStorageIntegratedExecutor(t, dir)
	s := newTestMySQLSession()
	mustExecSessionSQL(t, e, s, "", "create database app")
	mustExecSessionSQL(t, e, s, "app", "create table users(id bigint primary key auto_increment, name varchar(30))")
	mustExecSessionSQL(t, e, s, "app", "insert into users(id,name) values (NULL,'a'),(42,'b'),(NULL,'c')")
	require.Equal(t, "[[1] [42] [43]]", fmt.Sprint(mustQuerySessionSQL(t, e, s, "app", "select id from users order by id")))
	next, err := allocateAutoIncrementValue(dir, "app", "users", "id")
	require.NoError(t, err)
	require.Equal(t, uint64(44), next)
}

// An index-only source cannot scan unrelated rows.
type primaryOnlySource struct{ basic.BPlusTreeManager }

func (primaryOnlySource) FullScan(context.Context) ([]basic.Row, error) {
	return nil, fmt.Errorf("unexpected full scan")
}
func (primaryOnlySource) FetchByStorageKeys(_ context.Context, keys map[string]struct{}) ([]basic.Row, error) {
	if _, ok := keys["42"]; ok {
		return nil, fmt.Errorf("page for key 42 unavailable")
	}
	return nil, nil
}
func TestPrimaryConstraintAvoidsUnrelatedScans(t *testing.T) {
	d := &StorageIntegratedDMLExecutor{uniqueChecks: true}
	m := autoIncrementTestTableMeta()
	m.Columns[0].IsUnique = true
	check := func(id int64) error {
		return d.validateUniqueConstraints(context.Background(), []*InsertRowData{{ColumnValues: map[string]interface{}{"id": id}}}, m, &manager.TableStorageInfo{}, primaryOnlySource{})
	}
	require.NoError(t, check(41))
	require.ErrorContains(t, check(42), "page for key 42 unavailable")
	m.Columns = append(m.Columns, &metadata.ColumnMeta{Name: "email", Type: metadata.TypeVarchar, IsUnique: true})
	require.ErrorContains(t, check(41), "unexpected full scan")
}
