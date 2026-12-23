// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package websocket

import (
	"io"
	"net"
	"slices"
	"sync/atomic"
	"time"
)

// conn is a WebSocket connection. The reads do not show where a message ends.
type conn struct {
	net.Conn

	// network is the network connection below it. Closing it ends everything that still waits.
	network io.Closer
	// closed tells whether Close has been called.
	closed atomic.Bool
}

const (
	// closeTime is how long Close waits for the server.
	closeTime = time.Second
	// readSize is how many bytes a read returns at most.
	readSize = 4 << 10
	// writeSize is how many bytes a message holds at most.
	writeSize = 16 << 10
)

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
//   - error: the reason why the connection ended, or nil.
func (c *conn) Read(buffer []byte) (int, error) {
	// The library fills the buffer before it returns. With a large one, a message on a slow connection would look
	// like a server that sends nothing.
	return c.Conn.Read(buffer[:min(len(buffer), readSize)]) //nolint:wrapcheck // The caller compares it with io.EOF.
}

// Write sends the bytes as a binary message, or as several messages of up to 16 KiB.
//
// Parameters:
//   - packets: the bytes.
//
// Returns:
//   - int: the number of bytes that it has sent.
//   - error: the reason why the connection ended, or nil.
func (c *conn) Write(packets []byte) (int, error) {
	written := 0

	// The library answers a ping of the server between two messages. It ends the connection when it cannot do so for
	// five seconds.
	for message := range slices.Chunk(packets, writeSize) {
		sent, err := c.Conn.Write(message)

		written += sent

		if err != nil {
			return written, err //nolint:wrapcheck // The error of a connection stays as it is.
		}
	}

	return written, nil
}
