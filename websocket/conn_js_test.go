// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package websocket

import (
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRead proves that the reads do not show where a message ends [MQTT-6.0.0-2], and that nothing that arrived before
// the end of the connection is lost.
func TestRead(t *testing.T) {
	for _, test := range []struct {
		name   string
		reason string
		// want is the text of the error at the end.
		want string
		code int
	}{
		{"in good order", "", "EOF", 1000},
		{"server goes away", "", "EOF", 1001},
		{"without a status", "", "EOF", 1005},
		{"lost", "", "EOF", 1006},
		{"refused", "no\n\"entry\"", `server closed the connection with status 1008 and reason "no\n\"entry\""`, 1008},
	} {
		t.Run(test.name, func(t *testing.T) {
			server, conn := dial(t)

			server.send("ab")
			server.send("")
			server.send("cd")
			server.end(test.code, test.reason)

			got, err := io.ReadAll(io.LimitReader(conn, 3))
			require.NoError(t, err)
			assert.Equal(t, "abc", string(got))

			buffer := make([]byte, 10)
			count, err := conn.Read(buffer)
			require.NoError(t, err)
			assert.Equal(t, "d", string(buffer[:count]))

			for range 2 {
				_, err = conn.Read(buffer)
				require.EqualError(t, err, test.want)
			}

			_, err = conn.Write(buffer)
			require.EqualError(t, err, test.want)

			failure, refused := errors.AsType[*CloseError](err)
			assert.Equal(t, test.want != "EOF", refused)

			if refused {
				assert.Equal(t, test.code, failure.Code)
				assert.Equal(t, test.reason, failure.Reason)
			}
		})
	}
}

// TestReadText proves that text ends the connection, and that nothing after it counts [MQTT-6.0.0-1].
func TestReadText(t *testing.T) {
	server, conn := dial(t)

	server.send("before")
	server.emit("message", map[string]any{"data": "text"})
	server.send("after")

	got, err := io.ReadAll(conn)
	require.ErrorIs(t, err, errText)
	assert.Equal(t, "before", string(got))
	assert.Equal(t, []int{1000}, server.closed(t))

	server.end(1000, "")

	_, err = conn.Read(make([]byte, 1))
	require.ErrorIs(t, err, errText)
}

// TestSetDeadline proves that a deadline ends a read and a write, and not the connection.
//
// A deadline can still be set for the reads that follow the end of the connection.
func TestSetDeadline(t *testing.T) {
	server, conn := dial(t)
	buffer := make([]byte, 1)

	require.NoError(t, conn.SetDeadline(time.Now().Add(-time.Second)))
	_, err := conn.Read(buffer)
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	_, err = conn.Write(buffer)
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)

	require.NoError(t, conn.SetDeadline(time.Time{}))
	_, err = conn.Write(buffer)
	require.NoError(t, err)

	server.send("a")
	server.end(1008, "")
	time.Sleep(time.Millisecond)
	require.ErrorAs(t, conn.SetWriteDeadline(time.Time{}), new(*CloseError))
	require.NoError(t, conn.SetDeadline(time.Time{}))

	_, err = conn.Read(buffer)
	require.NoError(t, err)
	_, err = conn.Read(buffer)
	require.ErrorAs(t, err, new(*CloseError))
	require.ErrorAs(t, conn.SetDeadline(time.Time{}), new(*CloseError))
}

// TestClose proves that Close ends a read at once, also when the server does not answer, and that nothing can be written
// after it.
func TestClose(t *testing.T) {
	server, conn := dial(t)
	result := start(func() error {
		_, err := conn.Read(make([]byte, 1))

		return err
	})

	time.Sleep(time.Millisecond)
	require.NoError(t, conn.Close())

	_, err := conn.Write([]byte("a"))
	require.ErrorIs(t, err, net.ErrClosed)
	require.ErrorIs(t, <-result, net.ErrClosed)
	require.ErrorIs(t, conn.Close(), net.ErrClosed)
	assert.Equal(t, []int{1000}, server.closed(t))
	assert.Empty(t, server.sent())
}

// TestCloseWithUnreadMessage proves that Close drops what the client has not read.
func TestCloseWithUnreadMessage(t *testing.T) {
	server, conn := dial(t)

	server.send("ab")

	_, err := conn.Read(make([]byte, 1))
	require.NoError(t, err)
	require.NoError(t, conn.Close())

	_, err = conn.Read(make([]byte, 1))
	require.ErrorIs(t, err, net.ErrClosed)
	assert.Equal(t, []int{1000}, server.closed(t))
}
