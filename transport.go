// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// transport runs a connection from the CONNACK packet to its end.
//
// One goroutine reads and another one writes. The one that reads never waits for anything but the
// connection. A timer keeps the connection alive.
type transport struct {
	// life ends when the end of the connection is decided. Its cause is the reason, which is [ErrClosed]
	// when the application asked for the end.
	life context.Context //nolint:containedctx // It stands for the connection, not for a call.
	// stream reads the packets of the broker.
	stream *stream
	// session holds what the client and the broker exchange.
	session *sharedSession
	// terms holds what the session has to know about the connection.
	terms session.Terms
	// finish ends life.
	finish context.CancelCauseFunc
	// alarm goes off when the keep alive needs attention, and in the end to close the connection.
	alarm *time.Timer
	// challenges takes the AUTH packets of the broker during a re-authentication. It is nil otherwise.
	challenges chan<- *packet.Auth
	// drained is closed when the reader has stopped.
	drained chan struct{}
	// failure is the error of the last write, or nil.
	failure error
	// outgoing holds the bytes of the packets that wait for the writer and do not belong to the session.
	outgoing []byte
	// farewell holds the bytes of the DISCONNECT packet that ends the connection, if there is one.
	farewell []byte
	// info describes the connection.
	info Connection
	// keepAlive decides when the alarm goes off.
	keepAlive keepAlive
	// closeAt is when the alarm closes the connection after the end of life.
	closeAt time.Duration
	// mu guards challenges, failure, outgoing, farewell, keepAlive and closeAt, and the end of life.
	mu sync.Mutex
}

const (
	// drainTime is how long the client waits for the broker to close the connection after a DISCONNECT
	// packet. When the client closes first, the packet can be lost with the bytes that it has not read.
	drainTime = time.Second
	// spareSize is the most bytes of memory that the writer keeps for the next packets. It is several times
	// what the session hands out at once.
	spareSize = 256 << 10
)

// newTransport returns the transport of a connection that the broker accepted.
//
// Parameters:
//   - stream: the stream of the connection.
//   - info: the description of the connection.
//   - terms: what the session has to know about the connection.
//
// Returns:
//   - *transport: the transport. The caller has to run it.
func (c *Client) newTransport(stream *stream, info Connection, terms session.Terms) *transport {
	life, finish := context.WithCancelCause(context.Background())
	transport := &transport{
		life: life, stream: stream, session: c.session, terms: terms, finish: finish, alarm: nil,
		challenges: nil, drained: make(chan struct{}), failure: nil, outgoing: nil, farewell: nil, info: info,
		keepAlive: newKeepAlive(stream.written, info.KeepAlive, c.config.PingTimeout), closeAt: 0, mu: sync.Mutex{},
	}

	transport.mu.Lock()
	defer transport.mu.Unlock()

	// The client has been silent since its last packet of the handshake.
	silence := stream.now() - stream.written

	transport.alarm = time.AfterFunc(transport.keepAlive.interval-silence, transport.check)

	return transport
}

// check keeps the connection alive, or closes it when its time is over. The alarm calls it.
func (t *transport) check() {
	if !t.checkAlive() {
		t.fail(errSilent)

		// The connection can have ended before, for a reason that let it stay open until now.
		_ = t.stream.conn.Close()
	}
}

// checkAlive sends a PINGREQ packet when it is time to, and sets the alarm again.
//
// Returns:
//   - bool: false when the connection has to be closed.
func (t *transport) checkAlive() bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := t.stream.now()

	// An alarm of the keep alive can go off just when the connection ends. That is too early to close it.
	ping, wait := false, max(0, t.closeAt-now)
	if t.life.Err() == nil {
		ping, wait = t.keepAlive.next(now, t.stream.lastArrival())
	}

	if ping {
		t.outgoing, _ = packet.Append(t.outgoing, t.info.Version, new(packet.PingReq)) //nolint:errcheck // It is empty.
		notify(t.session.wake)
	}

	if wait == 0 {
		return false
	}

	t.alarm.Reset(wait)

	return true
}

// closeAfter sets the alarm to close the connection. The caller holds mu.
//
// Parameters:
//   - wait: the time from now.
func (t *transport) closeAfter(wait time.Duration) {
	t.closeAt = t.stream.now() + wait
	t.alarm.Reset(wait)
}

// collect puts together what the writer writes next.
//
// Parameters:
//   - batch: an empty slice with memory to use.
//
// Returns:
//   - []byte: the bytes of whole packets, or none.
//   - bool: true when nothing follows them.
func (t *transport) collect(batch []byte) ([]byte, bool) {
	reason := context.Cause(t.life)

	// After the application has asked for the end, the session has only acknowledgements left. After a failure
	// the broker gets none of what it has.
	if reason == nil || isPlainClose(reason) {
		extended, err := t.session.next(batch)
		if err != nil && reason == nil {
			// The next batch tells the broker why.
			t.fail(err)

			return nil, false
		}

		if err == nil {
			batch = extended
		}
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	batch = append(batch, t.outgoing...)
	t.outgoing = t.outgoing[:0]

	if reason != nil {
		batch = append(batch, t.farewell...)
	}

	if len(batch) > 0 {
		t.keepAlive.writing(t.stream.now(), len(batch))
	}

	return batch, reason != nil
}

// end decides how the connection ends. Only the first call has a say in that.
//
// Parameters:
//   - reason: why the connection ends.
//   - farewell: the bytes of the DISCONNECT packet. Without any, the connection is closed at once.
func (t *transport) end(reason error, farewell []byte) {
	t.mu.Lock()

	first := t.life.Err() == nil
	if first {
		t.farewell = farewell
		t.finish(reason)
		t.closeAfter(t.keepAlive.patience(t.stream.now()))
		notify(t.session.wake)
	}

	t.mu.Unlock()

	if first && len(farewell) == 0 {
		_ = t.stream.conn.Close()
	}
}

// fail ends the connection because of an error.
//
// Parameters:
//   - failure: the error.
func (t *transport) fail(failure error) {
	t.end(fmt.Errorf("%w: %w", ErrConnectionLost, failure), t.stream.lastWords(failure))
}

// handle acts on a packet of the broker.
//
// Parameters:
//   - received: the packet.
//
// Returns:
//   - error: the reason why the connection has to end, or nil.
func (t *transport) handle(received packet.Packet) error {
	switch received := received.(type) {
	case *packet.PingResp:
		// Its arrival has told the stream all there is to know.
		return nil
	case *packet.Auth:
		return t.passChallenge(received)
	case *packet.Disconnect:
		if t.info.Version == V5 {
			return newReasonError(packet.TypeDisconnect, received.ReasonCode, "", received.Properties)
		}
	default:
	}

	return t.session.handle(received)
}

// leave ends the connection because the application asks for it.
//
// Parameters:
//   - code: the reason code for the broker. 3.1.1 has only the one for a normal end. In the place of
//     another one the connection is closed without a packet, after which the broker publishes the will.
func (t *transport) leave(code ReasonCode) {
	t.end(ErrClosed, farewell(t.info.Version, code))
}

// outcome returns how the end went that the application asked for.
//
// Returns:
//   - error: the reason why the broker did not get the DISCONNECT packet, or nil.
func (t *transport) outcome() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	reason := context.Cause(t.life)

	switch {
	case !isPlainClose(reason):
		return reason
	case t.failure != nil && len(t.farewell) > 0:
		return fmt.Errorf("writing the DISCONNECT packet: %w", t.failure)
	default:
		return nil
	}
}

// read acts on the packets of the broker until the connection has ended.
func (t *transport) read() {
	defer close(t.drained)

	for {
		received, err := t.stream.next()
		if err == nil {
			err = t.handle(received)
		}

		if err != nil {
			t.fail(err)

			break
		}
	}

	// The broker can be busy sending, and must get to read the DISCONNECT packet.
	_, _ = io.Copy(io.Discard, t.stream.conn) //nolint:errcheck // The connection has ended either way.
}

// run carries the session until the connection has ended.
//
// Returns:
//   - error: the reason for the end.
func (t *transport) run() error {
	t.session.begin(t.terms)

	go t.read()

	t.write()

	t.mu.Lock()
	t.closeAfter(drainTime)
	t.mu.Unlock()

	<-t.drained
	t.alarm.Stop()

	_ = t.stream.conn.Close()

	reason := context.Cause(t.life)
	t.session.end(reason)

	return reason
}

// send passes a packet that does not belong to the session to the writer.
//
// Parameters:
//   - next: the packet.
//
// Returns:
//   - error: the reason why the packet cannot be sent, or nil.
func (t *transport) send(next packet.Packet) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.life.Err() != nil {
		return context.Cause(t.life)
	}

	outgoing, err := t.terms.Append(t.outgoing, next)
	if err != nil {
		return err //nolint:wrapcheck // The error names the packet.
	}

	t.outgoing = outgoing
	notify(t.session.wake)

	return nil
}

// write writes the packets of the client until the end of the connection.
func (t *transport) write() {
	var (
		batch []byte
		last  bool
	)

	for !last {
		<-t.session.wake

		batch, last = t.collect(batch)
		if len(batch) == 0 {
			continue
		}

		_, err := t.stream.conn.Write(batch)
		t.wrote(err)

		if err != nil {
			t.fail(err)

			// After a failed write there is no reason to wait for the broker.
			_ = t.stream.conn.Close()

			return
		}

		t.session.wrote()

		batch = spare(batch)
	}
}

// wrote notes the end of a write.
//
// Parameters:
//   - failure: the error of the write, or nil.
func (t *transport) wrote(failure error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.keepAlive.wrote(t.stream.now())

	t.failure = failure
}

// spare returns the memory of a batch that is written, for the next one.
//
// Parameters:
//   - batch: the batch.
//
// Returns:
//   - []byte: the memory, or nil after a large packet. That would otherwise hold its memory for as long as
//     the connection is idle.
func spare(batch []byte) []byte {
	if cap(batch) > spareSize {
		return nil
	}

	return batch[:0]
}
