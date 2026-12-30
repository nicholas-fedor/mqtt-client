// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// conn is a WebSocket connection. The reads do not show where a message ends.
type conn struct {
	net.Conn

	// network is the network connection below it. Closing it ends everything that still waits.
	network io.Closer
	// life ends with Close, or with the first read that fails for good. Its cause is [net.ErrClosed] or the error of
	// that read.
	life context.Context //nolint:containedctx // It stands for the connection, not for a call.
	// end ends life. Only the first error counts.
	end context.CancelCauseFunc
	// limit is the deadline of the writes.
	limit limit
	// setting guards the limit. A change holds it until the library has the same deadline.
	setting sync.Mutex
	// closed tells whether Close has been called.
	closed atomic.Bool
	// read tells whether Read has been called.
	read atomic.Bool
}

const (
	// closeTime is how long Close waits for the server, and a failed write for the reason of the server.
	closeTime = time.Second
	// readSize is how many bytes a read returns at most.
	readSize = 4 << 10
)

// newConn returns the connection of a client.
//
// Parameters:
//   - stream: the connection of the library.
//   - network: the network connection below it.
//
// Returns:
//   - *conn: the connection, without a deadline.
func newConn(stream net.Conn, network io.Closer) *conn {
	life, end := context.WithCancelCause(context.Background())

	return &conn{
		Conn: stream, network: network, life: life, end: end, setting: sync.Mutex{},
		limit: limit{at: time.Time{}, moved: make(chan struct{})}, closed: atomic.Bool{}, read: atomic.Bool{},
	}
}

// Close ends every read and write, and closes the connection. A server that does not agree to that within a second is
// left behind, and the connection then ends in the background within a few seconds.
//
// Returns:
//   - error: [net.ErrClosed] when the connection is closed already, another reason why it did not close in good order,
//     or nil. It is nil for a server that is left behind.
func (c *conn) Close() error {
	if c.closed.Swap(true) {
		return net.ErrClosed
	}

	c.end(net.ErrClosed)

	closed := make(chan error, 1)

	go func() { closed <- c.Conn.Close() }()

	select {
	case err := <-closed:
		return err
	case <-time.After(closeTime):
		// The library waits without a limit for the rest of a message that the server has begun. TLS can take a few
		// seconds to close, so that does not hold up the caller.
		go func() { _ = c.network.Close() }()

		return nil
	}
}

// Read reads up to 4 KiB.
//
// Parameters:
//   - buffer: takes the bytes.
//
// Returns:
//   - int: the number of bytes.
//   - error: the reason why the connection ended, or nil. It is [io.EOF] when the server closed it in good order, and a
//     [*CloseError] when it did so because of an error.
func (c *conn) Read(buffer []byte) (int, error) {
	c.read.Store(true)

	// The library fills the buffer before it returns. With a large one, a message on a slow connection would look
	// like a server that sends nothing.
	count, err := c.Conn.Read(buffer[:min(len(buffer), readSize)])
	if err != nil {
		err = explain(err)

		// The connection survives a deadline that passes between two reads.
		if !errors.Is(err, context.DeadlineExceeded) {
			c.end(err)
		}
	}

	return count, err
}
