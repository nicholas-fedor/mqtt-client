// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package link

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Transport runs a connection from the CONNACK packet to its end. A timer keeps the connection alive.
type Transport struct {
	// life ends when the end of the connection is decided. Its cause is the reason, which is [ErrClosed]
	// when the application asked for the end.
	life context.Context //nolint:containedctx // It stands for the connection, not for a call.
	// open ends when the client can send nothing more. That is before the end of life when a write fails. Its cause is
	// the reason.
	open context.Context //nolint:containedctx // It stands for the connection, not for a call.
	// stream reads the packets of the broker.
	stream *stream
	// exchanger runs the re-authentications, or is nil.
	exchanger *Exchanger
	// session holds what the client and the broker exchange.
	session *session.Session
	// receive takes a message of the broker. It must not wait. Its error is the reason why the connection has to end.
	receive func(publish *packet.Publish) error
	// refusal returns the error for a refusal by the broker.
	refusal session.Refusal
	// finish ends life, and open with it.
	finish context.CancelCauseFunc
	// shut ends open.
	shut context.CancelCauseFunc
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
	// terms holds what the session has to know about the connection.
	terms session.Terms
	// keepAlive decides when the alarm goes off.
	keepAlive keepAlive
	// closeAt is when the alarm closes the connection. It is 0 as long as the keep alive decides that.
	closeAt time.Duration
	// mu guards challenges, failure, outgoing, farewell, keepAlive and closeAt, and the end of life and open.
	mu sync.Mutex
}

// Config holds what a transport has to know about the client and the connection.
type Config struct {
	// Receive takes a message of the broker. It must not wait. Its error is the reason why the connection has to end.
	Receive func(publish *packet.Publish) error
	// Terms holds what the session has to know about the connection.
	Terms session.Terms
	// KeepAlive is the longest time that the client can be silent, or 0 for any time.
	KeepAlive time.Duration
	// PingTimeout is how long the broker can take to react.
	PingTimeout time.Duration
}

// drainTime is how long the client waits for the broker to close the connection after a DISCONNECT
// packet. When the client closes first, the packet can be lost with the bytes that it has not read.
// After a failed write the client waits as long for the reason of the broker.
const drainTime = time.Second

// NewTransport returns the transport of a connection.
//
// Parameters:
//   - opened: the handshake with which the broker accepted the client.
//   - shared: holds what the client and the broker exchange.
//   - config: what the transport has to know.
//
// Returns:
//   - *Transport: the transport. The caller has to run it.
func NewTransport(opened *Handshake, shared *session.Session, config Config) *Transport {
	stream := opened.stream
	life, finish := context.WithCancelCause(context.Background())
	open, shut := context.WithCancelCause(life)
	transport := &Transport{
		life: life, open: open, stream: stream, exchanger: opened.exchanger, session: shared,
		receive: config.Receive, refusal: opened.refusal, terms: config.Terms, finish: finish, shut: shut, alarm: nil,
		challenges: nil, drained: make(chan struct{}), failure: nil, outgoing: nil, farewell: nil,
		keepAlive: newKeepAlive(stream.written, config.KeepAlive, config.PingTimeout), closeAt: 0, mu: sync.Mutex{},
	}

	transport.mu.Lock()
	defer transport.mu.Unlock()

	// The client has been silent since its last packet of the handshake.
	silence := stream.now() - stream.written

	transport.alarm = time.AfterFunc(transport.keepAlive.interval-silence, transport.check)

	return transport
}

// Close closes the network connection at once, which ends every read and write.
func (t *Transport) Close() {
	_ = t.stream.conn.Close()
}

// IsOpen reports whether the client can still send.
//
// Returns:
//   - bool: true when it can. It is false once the connection has begun to end.
func (t *Transport) IsOpen() bool {
	return t.open.Err() == nil
}

// Leave ends the connection because the application asks for it.
//
// Parameters:
//   - code: the reason code for the broker. 3.1.1 has only the one for a normal end. In the place of
//     another one the connection is closed without a packet, after which the broker publishes the will.
//   - properties: the properties of the packet, or nil. 3.1.1 has none.
//
// Returns:
//   - bool: false when the end of the connection was decided before.
func (t *Transport) Leave(code packet.ReasonCode, properties *packet.Properties) bool {
	return t.end(ErrClosed, farewell(t.terms.Version, code, properties))
}

// Outcome returns how the end went that the application asked for.
//
// Returns:
//   - error: the reason why the broker did not get the DISCONNECT packet, or nil.
func (t *Transport) Outcome() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	reason := context.Cause(t.life)

	switch {
	case !IsPlainClose(reason):
		return reason
	case t.failure != nil && len(t.farewell) > 0:
		return fmt.Errorf("writing the DISCONNECT packet: %w", t.failure)
	default:
		return nil
	}
}

// Reason returns why the client can send nothing more.
//
// Returns:
//   - error: the reason for the end of the connection, the failed write as long as that is not decided, or nil.
func (t *Transport) Reason() error {
	if t.life.Err() != nil {
		return context.Cause(t.life)
	}

	return context.Cause(t.open)
}

// Run carries the session until the connection has ended.
//
// Returns:
//   - error: the reason for the end.
func (t *Transport) Run() error {
	t.session.Begin(t.terms)

	go t.read()

	t.write()

	t.mu.Lock()
	t.closeAfter(drainTime)
	t.mu.Unlock()

	<-t.drained
	t.alarm.Stop()

	t.Close()

	reason := context.Cause(t.life)
	t.session.End(reason)

	return reason
}

// Version returns the version of the connection.
//
// Returns:
//   - packet.Version: the version.
func (t *Transport) Version() packet.Version {
	return t.terms.Version
}

// check keeps the connection alive, or closes it when its time is over. The alarm calls it.
func (t *Transport) check() {
	if !t.checkAlive() {
		t.Close()
	}
}

// checkAlive sends a PINGREQ packet when it is time to, and sets the alarm again. It decides how the connection ends
// when the time is over.
//
// Returns:
//   - bool: false when the caller has to close the connection.
func (t *Transport) checkAlive() bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := t.stream.now()

	// An alarm of the keep alive can go off just when the connection ends. That is too early to close it.
	ping, wait := false, max(0, t.closeAt-now)
	if t.closeAt == 0 {
		ping, wait = t.keepAlive.next(now, t.stream.lastArrival())
	}

	if ping {
		//nolint:errcheck // The packet is empty.
		t.outgoing, _ = packet.Append(t.outgoing, t.terms.Version, new(packet.PingReq))
		t.session.Wake()
	}

	if wait == 0 {
		// The end can be decided already, for a reason that let the connection stay open until now.
		t.decide(cmp.Or(context.Cause(t.open), lost(errSilent)), nil)

		return false
	}

	t.alarm.Reset(wait)

	return true
}

// closeAfter sets the alarm to close the connection. The caller holds mu.
//
// Parameters:
//   - wait: the time from now.
func (t *Transport) closeAfter(wait time.Duration) {
	t.closeAt = t.stream.now() + wait
	t.alarm.Reset(wait)
}

// decide decides how the connection ends. Only the first call has a say in that. The caller holds mu.
//
// Parameters:
//   - reason: why the connection ends.
//   - farewell: the bytes of the DISCONNECT packet. Without any the caller closes the connection.
//
// Returns:
//   - bool: true for the first call.
func (t *Transport) decide(reason error, farewell []byte) bool {
	if t.life.Err() != nil {
		return false
	}

	t.farewell = farewell
	t.finish(reason)
	t.session.Fail(reason)
	t.closeAfter(t.keepAlive.patience(t.stream.now()))
	t.session.Wake()

	return true
}

// end ends the connection, unless its end is decided already.
//
// Parameters:
//   - reason: why the connection ends.
//   - farewell: the bytes of the DISCONNECT packet. Without any, and after a failed write, the connection is
//     closed at once.
//
// Returns:
//   - bool: false when the end was decided before.
func (t *Transport) end(reason error, farewell []byte) bool {
	t.mu.Lock()

	first, writable := t.decide(reason, farewell), t.failure == nil
	t.mu.Unlock()

	if first && (len(farewell) == 0 || !writable) {
		t.Close()
	}

	return first
}

// fail ends the connection because of an error.
//
// Parameters:
//   - failure: the error.
func (t *Transport) fail(failure error) {
	t.end(lost(failure), t.stream.lastWords(failure))
}

// handle acts on a packet of the broker.
//
// Parameters:
//   - received: the packet.
//
// Returns:
//   - error: the reason why the connection has to end, or nil.
func (t *Transport) handle(received packet.Packet) error {
	switch received := received.(type) {
	case *packet.Publish:
		// The client could not acknowledge it anymore, so a broker that resumes the session would send it again.
		if t.IsOpen() {
			return t.receive(received)
		}

		return nil
	case *packet.PingResp:
		// Its arrival has told the stream all there is to know.
		return nil
	case *packet.Auth:
		return t.passChallenge(received)
	case *packet.Disconnect:
		if t.terms.Version == packet.V5 {
			return t.refusal(packet.TypeDisconnect, received.ReasonCode, "", received.Properties)
		}
	default:
	}

	return t.session.Handle(received) //nolint:wrapcheck // The error names the packet.
}

// origin returns the error that broke the connection.
//
// Parameters:
//   - failure: the error at hand.
//
// Returns:
//   - error: the error of the last write if that failed, because the one at hand can follow from it. A packet that
//     breaks a rule does not, so its error stays.
func (t *Transport) origin(failure error) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.failure != nil && packet.CodeOf(failure) == packet.UnspecifiedError {
		return t.failure
	}

	return failure
}

// read acts on the packets of the broker until the connection has ended.
func (t *Transport) read() {
	defer close(t.drained)

	for {
		received, err := t.stream.next()
		if err == nil {
			err = t.handle(received)
		} else {
			err = t.origin(err)
		}

		if err != nil {
			t.fail(err)

			break
		}
	}

	// The broker can be busy sending, and must get to read the DISCONNECT packet.
	_, _ = io.Copy(io.Discard, t.stream.conn) //nolint:errcheck // The connection has ended either way.
}

// lost describes the error that ends a connection.
//
// Parameters:
//   - failure: the error.
//
// Returns:
//   - error: an [ErrConnectionLost] that wraps the error.
func lost(failure error) error {
	return fmt.Errorf("%w: %w", ErrConnectionLost, failure)
}
