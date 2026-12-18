package protocol

import (
	"github.com/stretchr/testify/require"
	"testing"
)

func TestPreparedCompiledBind(t *testing.T) {
	var m PreparedStatementManager
	m.statements = make(map[uint32]*PreparedStatement)
	stmt, err := m.Prepare("select '?' from t where id=? and s=? /* ? */")
	require.NoError(t, err)
	for _, v := range [][]any{{int64(1), "a'b"}, {int64(2), nil}} {
		require.Equal(t, BindPreparedSQL(stmt.SQL, v), stmt.Bind(v))
	}
	require.Len(t, stmt.positions, 2)
}

func TestPreparedCompiledPoint(t *testing.T) {
	m := NewPreparedStatementManager()
	stmt, err := m.Prepare("select id,n from accounts where id=? for update")
	require.NoError(t, err)
	p := stmt.BoundPoint(stmt.Bind([]any{int64(33)}))
	require.NotNil(t, p)
	p.Select.Lock = ""
	require.NotEmpty(t, stmt.BoundPoint(stmt.Bind([]any{int64(42)})).Select.Lock)
	require.Nil(t, stmt.BoundPoint(stmt.Bind([]any{"42"})))
	require.Nil(t, stmt.BoundPoint("select id,n from accounts where id=42 or 1=1 for update"))
}
