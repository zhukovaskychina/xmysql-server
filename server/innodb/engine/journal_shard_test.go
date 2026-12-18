package engine

import (
	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/conf"
	"testing"
	"time"
)

func TestTransactionJournalSeparateFlush(t *testing.T) {
	dir := t.TempDir()
	e := &XMySQLExecutor{conf: &conf.Cfg{DataDir: dir}}
	defer e.closeTransactionJournals()
	a := journalShardFor(transactionJournalPath(dir, "first"))
	second := "second"
	for journalShardFor(transactionJournalPath(dir, second)) == a {
		second += "b"
	}
	require.NoError(t, e.persistTransactionCommitRecord("first", "a", nil))
	require.NoError(t, e.persistTransactionCommitRecord(second, "b", nil))
	a.Lock()
	defer a.Unlock()
	done := make(chan error, 1)
	go func() { done <- e.syncTransactionJournalID(second) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("unrelated journal blocked")
	}
}

func TestTransactionJournalFenceRetry(t *testing.T) {
	dir := t.TempDir()
	e := &XMySQLExecutor{conf: &conf.Cfg{DataDir: dir}}
	defer e.closeTransactionJournals()
	path := transactionJournalPath(dir, "id")
	shard := journalShardFor(path)
	require.NoError(t, e.persistTransactionCommitRecord("id", "a", nil))
	require.NoError(t, e.syncTransactionJournalID("id"))
	shard.Lock()
	clean := !shard.files[path].dirty
	shard.Unlock()
	require.True(t, clean)
	require.NoError(t, e.persistTransactionCommitRecord("id", "b", nil))
	shard.Lock()
	file := shard.files[path]
	err := file.Close()
	shard.Unlock()
	require.NoError(t, err)
	require.Error(t, e.syncTransactionJournalID("id"))
	require.Error(t, e.syncTransactionJournalID("id"))
}
