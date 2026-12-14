package metadata

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
)

func TestVectorColumnValidation(t *testing.T) {
	ok := &ColumnMeta{Name: "v", Type: TypeVector, Length: 3}
	require.NoError(t, ok.Validate())
	require.Equal(t, "VECTOR(3)", ok.SQLType())
	require.Error(t, (&ColumnMeta{Name: "v", Type: TypeVector, Length: 0}).Validate())
	require.Error(t, (&ColumnMeta{Name: "v", Type: TypeVector, Length: 16384}).Validate())
}

func TestVectorColumnDefinition(t *testing.T) {
	col := &Column{Name: "v", DataType: TypeVector, CharMaxLength: 3}
	require.NoError(t, col.Validate())
	require.Contains(t, col.SQL(), "`v` VECTOR(3)")

	raw := []byte{0, 0, 0x80, 0x3f}
	value, err := ToBasicValue(raw, col)
	require.NoError(t, err)
	require.Equal(t, basic.ValueTypeVector, value.Type())

	back, err := FromBasicValue(value, col)
	require.NoError(t, err)
	require.Equal(t, raw, back)
}
