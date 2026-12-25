// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtttest

import (
	"io"
	"net"
	"sync"
	"time"
)

// outbox is the network connection to a client. Writing to it and closing it do not wait for the client.
//
// A connection in memory has no buffer. The goroutine that reads would otherwise wait for a client that is writing
// itself. TLS lies above the outbox, because it also writes on its own, for example an alert.
type outbox struct {
	net.Conn

	// changed wakes the writer when queue or closed has changed.
	changed *sync.Cond
	// drained is closed when the client sends nothing more.
	drained chan struct{}
	// queue holds the bytes that wait to be written.
	queue []byte
	// mu guards queue and closed.
	mu sync.Mutex
	// closed reports that nothing follows what is in the queue.
	closed bool
}

// newOutbox returns the outbox for a connection. It only collects the bytes until someone delivers them.
//
// Parameters:
//   - network: the connection.
//
// Returns:
//   - *outbox: the outbox.
func newOutbox(network net.Conn) *outbox {
	box := &outbox{
		Conn: network, changed: nil, drained: make(chan struct{}), queue: nil, mu: sync.Mutex{}, closed: false,
	}

	box.changed = sync.NewCond(&box.mu)

	return box
}

// Close has the connection closed when the client has read what is in the queue.
//
// Returns:
//   - error: always nil.
func (o *outbox) Close() error {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.closed = true
	o.changed.Signal()

	return nil
}

// SetWriteDeadline does nothing. TLS sets a deadline when it closes, which would drop what is in the queue.
//
// Returns:
//   - error: always nil.
func (*outbox) SetWriteDeadline(time.Time) error {
	return nil
}

// Write puts bytes into the queue.
//
// Parameters:
//   - data: the bytes. They are copied.
//
// Returns:
//   - int: the number of bytes.
//   - error: [net.ErrClosed] after Close, or nil.
func (o *outbox) Write(data []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.closed {
		return 0, net.ErrClosed
	}

	o.queue = append(o.queue, data...)
	o.changed.Signal()

	return len(data), nil
}

// deliver writes what is in the queue until the outbox is closed. Then it closes the connection.
func (o *outbox) deliver() {
	for queue := o.next(); len(queue) > 0; queue = o.next() {
		_, _ = o.Conn.Write(queue) //nolint:errcheck // Packets of a client that has gone can still be there to read.
	}

	// TCP resets a connection that closes while the client still sends. The client then loses what it has not read. So
	// the broker first ends only its own direction, and waits until the client has ended the other one.
	half, ok := o.Conn.(interface{ CloseWrite() error })
	if ok && half.CloseWrite() == nil {
		<-o.drained
	}

	_ = o.Conn.Close()
}

// drain discards what the client still sends, until the connection ends.
func (o *outbox) drain() {
	_, _ = io.Copy(io.Discard, o.Conn) //nolint:errcheck // Every connection ends with an error or an EOF.

	close(o.drained)
}

// next waits for bytes that the client should get.
//
// Returns:
//   - []byte: the bytes, or nothing after the last ones.
func (o *outbox) next() []byte {
	o.mu.Lock()
	defer o.mu.Unlock()

	for len(o.queue) == 0 && !o.closed {
		o.changed.Wait()
	}

	queue := o.queue

	o.queue = nil

	return queue
}
