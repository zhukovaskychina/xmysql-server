package replication

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNativeVectorRoundTrip(t *testing.T) {
	change := RowChange{
		Table:       "app.docs",
		Columns:     []string{"v"},
		ColumnTypes: map[string]string{"v": "VECTOR(3)"},
		After:       map[string]interface{}{"v": []byte{0, 0, 0x80, 0x3f, 0, 0, 0, 0, 0, 0, 0, 0}},
	}
	decoded, err := decodeRowChangeForTest(t, encodeRowChangeForTest(t, change))
	require.NoError(t, err)
	require.Equal(t, change.After["v"], decoded.After["v"])
}

func TestNativeVectorRejectsWrongLength(t *testing.T) {
	change := RowChange{
		Table:       "app.docs",
		Columns:     []string{"v"},
		ColumnTypes: map[string]string{"v": "VECTOR(3)"},
		After:       map[string]interface{}{"v": []byte{0, 0, 0x80, 0x3f, 0, 0, 0, 0}},
	}
	_, err := decodeRowChangeForTest(t, encodeRowChangeForTest(t, change))
	require.Error(t, err)
}

func encodeRowChangeForTest(t *testing.T, change RowChange) []NativeBinlogEvent {
	t.Helper()
	base := BinlogEvent{Timestamp: time.Unix(1, 0), ServerID: 7}
	tableID := nativeTableIDForChange(change.Table)
	tableMap := buildNativeTableMapEventForChange(base, 100, tableID, change, change.Columns)
	rows := buildNativeRowsEventForChanges(base, 100, tableID, []RowChange{change}, change.Columns)
	return []NativeBinlogEvent{
		{File: "binlog.000001", Position: 100, Type: 19, Raw: tableMap},
		{File: "binlog.000001", Position: 100, Type: rows[4], Raw: rows},
	}
}

func decodeRowChangeForTest(t *testing.T, events []NativeBinlogEvent) (RowChange, error) {
	t.Helper()
	decoded, err := NewNativeBinlogDecoder().Decode(events)
	if err != nil {
		return RowChange{}, err
	}
	require.Len(t, decoded, 1)
	return decoded[0], nil
}
