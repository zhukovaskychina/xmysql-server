package sqlparser

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseVectorColumn(t *testing.T) {
	stmt, err := Parse("CREATE TABLE t (v VECTOR(3))")
	require.NoError(t, err)
	ddl, ok := stmt.(*DDL)
	require.True(t, ok)
	ct := ddl.TableSpec.Columns[0].Type
	require.Equal(t, "vector", ct.Type)
	require.NotNil(t, ct.Length)
	require.Equal(t, "3", String(ct.Length))
}
