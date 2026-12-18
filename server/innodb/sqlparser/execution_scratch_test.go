package sqlparser

import (
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExecutionScratchIsolation(t *testing.T) {
	const workers = 24
	var wg sync.WaitGroup
	for worker := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sql := fmt.Sprintf("select a,b from t where a=%d for update", worker)
			first, err := ParseForExecution(sql)
			if err != nil {
				t.Error(err)
				return
			}
			want := String(first.AST)
			for i := range 64 {
				if _, err := ParseForExecution("update t set a="); err == nil {
					t.Error("accepted invalid update")
					return
				}
				parsed, err := ParseForExecution(fmt.Sprintf("update t set b=b+1 where a=%d", i))
				if err != nil || parsed.Family != StatementFamilyUpdate {
					t.Errorf("update: %v", err)
					return
				}
				if got := String(first.AST); got != want {
					t.Errorf("reused parser changed %q to %q", want, got)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestExecutionScratchGrammarBoundary(t *testing.T) {
	for _, q := range []string{"Begin", "ROLLBACK", "commit", "sElEcT id from a where id=1", "update a set b=3", "insert into a values (1)", "delete from a where id=2", "select 1; drop table a", "update a set b=1; rollback", "select a from"} {
		expected, parseErr := Parse(q)
		got, err := ParseForExecution(q)
		if parseErr != nil {
			require.Error(t, err, q)
			continue
		}
		require.NoError(t, err, q)
		require.Equal(t, q, got.RawSQL)
		require.True(t, got.Complete)
		require.Equal(t, String(expected), String(got.AST), q)
	}
}
func BenchmarkPointExecutionParse(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		_, err := ParseForExecution("select id,n from accounts where id=1234567 for update")
		if err != nil {
			b.Fatal(err)
		}
	}
}
