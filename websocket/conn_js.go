// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package websocket

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"time"
)

// conn is a WebSocket connection of the browser.
//
// The browser hands over whole messages at any time, so a pipe turns them into a stream. That pipe is
// the embedded connection.
type conn struct {
	net.Conn

	// writes is the pipe that takes the writes. They end with the connection, while the client can still read what
	// arrived before.
	writes net.Conn
	// socket is the connection of the browser.
	socket *socket
	// closed tells whether Close has been called.
	closed atomic.Bool
}

// Close ends every read and write, and closes the connection in the background.
//
// Returns:
//   - error: [net.ErrClosed] when the connection is closed already, or nil.
func (c *conn) Close() error {
	if c.closed.Swap(true) {
		return net.ErrClosed
	}

	c.socket.end(net.ErrClosed)

	_ = c.writes.Close()

	return c.Conn.Close() //nolint:wrapcheck // A pipe has no error.
}

// Read reads the bytes of the broker, also those that arrived before the end of the connection.
//
// Parameters:
//   - buffer: takes the bytes.
//
// Returns:
//   - int: the number of bytes.
//   - error: the reason why the connection ended, or nil. It is [io.EOF] when the server closed it in good order, and a
//     [*CloseError] when it did so because of an error.
func (c *conn) Read(buffer []byte) (int, error) {
	count, err := c.Conn.Read(buffer)

	return count, c.explain(err)
}

// SetDeadline bounds the reads and the writes, also those that wait already.
//
// Parameters:
//   - deadline: the time, or the zero value for no limit.
//
// Returns:
//   - error: the reason why the connection ended when the client has read everything, or nil.
func (c *conn) SetDeadline(deadline time.Time) error {
	// The client may have more to read after the end of the connection.
	_ = c.SetWriteDeadline(deadline) //nolint:errcheck // It fails only after the end, when no write waits.

	return c.explain(c.SetReadDeadline(deadline))
}

// SetWriteDeadline bounds the writes, also one that waits already.
//
// Parameters:
//   - deadline: the time, or the zero value for no limit.
//
// Returns:
//   - error: the reason why the connection ended, or nil.
func (c *conn) SetWriteDeadline(deadline time.Time) error {
	return c.explain(c.writes.SetWriteDeadline(deadline))
}

// Write sends the bytes in binary messages of up to 16 KiB.
//
// It waits while the browser still has more than 16 KiB to send, or up to 256 KiB on a fast connection.
//
// Parameters:
//   - packets: the bytes.
//
// Returns:
//   - int: the number of bytes that the browser has taken.
//   - error: the reason why the connection ended, or nil.
func (c *conn) Write(packets []byte) (int, error) {
	count, err := c.writes.Write(packets)

	return count, c.explain(err)
}

// explain puts the reason why the connection ended in the place of the error of the pipe.
//
// Parameters:
//   - failure: the error of the pipe, or nil.
//
// Returns:
//   - error: the reason, or the error itself when it does not report the end of the pipe.
func (c *conn) explain(failure error) error {
	switch {
	case !errors.Is(failure, io.EOF) && !errors.Is(failure, io.ErrClosedPipe):
		return failure
	case c.closed.Load():
		return net.ErrClosed
	default:
		return context.Cause(c.socket.life)
	}
}
