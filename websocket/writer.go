// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"context"
	"errors"
	"slices"
	"time"
)

// limit is a deadline of the writes.
type limit struct {
	// at is the time, or the zero value for no limit.
	at time.Time
	// moved is closed when another deadline takes the place of this one.
	moved chan struct{}
}

// SetDeadline bounds the reads and the writes, also those that wait already.
//
// Parameters:
//   - deadline: the time, or the zero value for no limit.
//
// Returns:
//   - error: the reason why the connection takes no deadline, or nil.
func (c *conn) SetDeadline(deadline time.Time) error {
	return c.move(deadline, c.Conn.SetDeadline)
}

// SetWriteDeadline bounds the writes, also one that waits already.
//
// Parameters:
//   - deadline: the time, or the zero value for no limit.
//
// Returns:
//   - error: the reason why the connection takes no deadline, or nil.
func (c *conn) SetWriteDeadline(deadline time.Time) error {
	return c.move(deadline, c.Conn.SetWriteDeadline)
}

// Write sends the bytes as a binary message, or as several messages of up to 16 KiB.
//
// Parameters:
//   - packets: the bytes.
//
// Returns:
//   - int: the number of bytes that it has sent.
//   - error: the reason why the connection ended, or nil. It is a [*CloseError] when a read got one.
func (c *conn) Write(packets []byte) (int, error) {
	written := 0

	// The library answers a ping of the server between two messages. It ends the connection when it cannot do so for
	// five seconds.
	for message := range slices.Chunk(packets, messageSize) {
		sent, err := c.Conn.Write(message)

		written += sent

		if err != nil {
			return written, c.reason(err)
		}
	}

	return written, nil
}

// await waits up to a second for the end of the connection.
//
// The deadline of the writes ends the wait too, also one that is set during it.
func (c *conn) await() {
	enough := time.After(closeTime)

	for {
		c.setting.Lock()

		current := c.limit
		c.setting.Unlock()

		var expired <-chan time.Time

		if !current.at.IsZero() {
			expired = time.After(time.Until(current.at))
		}

		select {
		case <-c.life.Done():
			return
		case <-enough:
			return
		case <-expired:
			return
		case <-current.moved:
		}
	}
}

// move sets a deadline, also for a write that waits for the reason of the server.
//
// Parameters:
//   - deadline: the time, or the zero value for no limit.
//   - set: sets the deadline of the library.
//
// Returns:
//   - error: the reason why the library takes no deadline, or nil.
func (c *conn) move(deadline time.Time, set func(time.Time) error) error {
	c.setting.Lock()
	defer c.setting.Unlock()

	close(c.limit.moved)

	c.limit = limit{at: deadline, moved: make(chan struct{})}

	return set(deadline)
}

// reason finds out why a write failed.
//
// The library refuses writes as soon as it answers the close message of the server. A server can also close the network
// connection right after that message. The read that gets the message returns only later, so this waits for a read that
// fails. It does not wait before the first read, because a client that writes first reads only after the write returns.
// It does not wait after a deadline or Close either.
//
// Parameters:
//   - failure: the error of the write.
//
// Returns:
//   - error: the [*CloseError] of the read, or else the failure itself.
func (c *conn) reason(failure error) error {
	// The library cancels a write that is under way when its deadline passes.
	expired := errors.Is(failure, context.DeadlineExceeded) || errors.Is(failure, context.Canceled)
	if expired || c.closed.Load() || !c.read.Load() {
		return failure
	}

	c.await()

	if refusal, ok := errors.AsType[*CloseError](context.Cause(c.life)); ok {
		return refusal
	}

	return failure
}
