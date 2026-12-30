// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package link

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// deafConn is a connection whose other side no longer reads.
//
// The client can still read what it sent before.
type deafConn struct {
	net.Conn

	// reason is the error of a read, or nil for a read of the connection.
	reason error
	// end is the error of a read of the connection that fails, or nil for the error of the connection.
	end error
}

// Read reads from the connection.
func (d *deafConn) Read(buffer []byte) (int, error) {
	if d.reason != nil {
		return 0, d.reason
	}

	count, err := d.Conn.Read(buffer)
	if err != nil && d.end != nil {
		err = d.end
	}

	return count, err
}

// Write fails.
func (*deafConn) Write([]byte) (int, error) {
	return 0, errStub
}

// TestHandshakeRefusedEarly proves that the client reads the answer of a broker that has read only a part of the packet.
//
// Without a refusal, the error is that of the write. A broker that stays silent holds it up for a second.
func TestHandshakeRefusedEarly(t *testing.T) {
	t.Parallel()

	const failed = "waiting for the CONNACK packet: stub"

	for name, test := range map[string]struct {
		text   string
		answer []byte
		wait   time.Duration
	}{
		"refused":   {"refused: CONNACK Unsupported Protocol Version (0x84)", refused, 0},
		"accepted":  {failed, accepted, 0},
		"malformed": {failed, []byte{0x20, 0}, 0},
		"TLS":       {errNeedsTLS.Error(), []byte("\x15\x03\x03\x00\x02\x02\x0a"), 0},
		"silent":    {failed, nil, time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				near, far := net.Pipe()
				opening, err := NewHandshake(&packet.Connect{Version: packet.V5}, 0, nil, refuse)
				require.NoError(t, err)

				begin := time.Now()
				result := start(func() error {
					_, err := opening.Run(t.Context(), &deafConn{Conn: near})

					return err
				})

				if test.answer != nil {
					wire.NewBroker(t, far).Send(test.answer)
				}

				require.EqualError(t, <-result, test.text)
				assert.Equal(t, test.wait, time.Since(begin))
				assert.False(t, opening.requested)
			})
		})
	}
}

// TestHandshakeCutOff proves that a failed write gives way to the reason of the server that a read gets.
//
// A read that only finds the connection broken says no more than the write.
func TestHandshakeCutOff(t *testing.T) {
	t.Parallel()

	refusal := errors.New("status 1008")
	alert := &net.OpError{Op: "remote error", Err: errors.New("tls: bad certificate")}

	// The cases hold the error of the read, and the error that the handshake returns.
	for name, test := range map[string]struct{ reason, want error }{
		"reason":     {refusal, refusal},
		"TLS alert":  {alert, alert},
		"end":        {io.EOF, errStub},
		"closed":     {net.ErrClosed, errStub},
		"reset":      {&net.OpError{Op: "read", Err: errors.New("connection reset by peer")}, errStub},
		"cut packet": {io.ErrUnexpectedEOF, errStub},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			near, _ := net.Pipe()
			opening, err := NewHandshake(&packet.Connect{Version: packet.V5}, 0, nil, refuse)
			require.NoError(t, err)

			_, err = opening.Run(t.Context(), &deafConn{Conn: near, reason: test.reason})
			require.ErrorIs(t, err, test.want)

			lost, ok := errors.AsType[*NetworkError](err)
			require.True(t, ok)
			assert.True(t, lost.EndedUnanswered)
		})
	}
}

// TestHandshakeCutOffByTheClient proves that a failed write stays the reason when the client itself ends the read.
//
// Such a read of a WebSocket connection fails with [context.Canceled].
func TestHandshakeCutOffByTheClient(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		near, _ := net.Pipe()
		opening, err := NewHandshake(&packet.Connect{Version: packet.V5}, 0, nil, refuse)
		require.NoError(t, err)

		_, err = opening.Run(t.Context(), &deafConn{Conn: near, end: context.Canceled})
		require.ErrorIs(t, err, errStub)
	})
}

// TestHandshakeClosed proves that nothing follows the DISCONNECT packet.
func TestHandshakeClosed(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		network := wire.NewNetwork(t)
		result := start(func() error { network.Accept().ExpectClose(); return nil })

		conn, err := network.Dial(t.Context(), "", "")
		require.NoError(t, err)

		opening, err := NewHandshake(&packet.Connect{Version: packet.V5}, 0, nil, refuse)
		require.NoError(t, err)

		opening.stream = newStream(conn, packet.V5, 0)
		opening.close(normalEnd)
		require.ErrorIs(t, opening.write(t.Context(), pingReq), net.ErrClosed)
		require.NoError(t, <-result)

		ended, end := context.WithCancel(t.Context())
		end()

		require.NoError(t, opening.writing.Take(t.Context()))
		require.ErrorIs(t, opening.write(ended, pingReq), context.Canceled)
	})
}
