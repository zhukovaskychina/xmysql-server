package net

import (
	"github.com/stretchr/testify/require"
	"io"
	stdnet "net"
	"testing"
)

func TestMysqlTCPConnBatchWriteOutcome(t *testing.T) {
	server, client := stdnet.Pipe()
	defer server.Close()
	defer client.Close()
	c := newMySQLTCPConn(server)
	read := make(chan string, 1)
	go func() { var b [4]byte; _, _ = io.ReadFull(client, b[:]); read <- string(b[:]) }()
	n, err := c.send([][]byte{[]byte("ab"), []byte("cd")})
	require.NoError(t, err)
	require.Equal(t, 4, n)
	require.Equal(t, "abcd", <-read)
	require.NoError(t, client.Close())
	_, err = c.send([][]byte{[]byte("after-close")})
	require.Error(t, err)
}
