package protocol

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/common"
)

func TestProtocolColumnTypeVector(t *testing.T) {
	typ, length, flags, _ := common.GetProtocolColumnTypeInfo("VECTOR(3)")
	require.Equal(t, byte(242), typ)
	require.Equal(t, uint32(12), length)
	require.NotZero(t, flags&uint16(common.BinaryFlag))
}

func TestTextRowPacketPreservesVectorBytes(t *testing.T) {
	e := NewMySQLResultSetEncoder()
	raw := []byte{0x00, 0xFB, 0x01}
	packet := e.WriteRowDataPacket([]interface{}{raw})
	require.True(t, bytes.Contains(packet, raw))
	require.False(t, bytes.Contains(packet, []byte(fmt.Sprintf("%v", raw))))
}
