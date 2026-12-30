// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package link

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/nicholas-fedor/mqtt-client/internal/order"
	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Handshake opens an MQTT connection on a network connection.
type Handshake struct {
	// stream reads the packets of the broker. It is nil until the handshake runs.
	stream *stream
	// exchanger runs an enhanced authentication, or is nil.
	exchanger *Exchanger
	// connect is the CONNECT packet.
	connect *packet.Connect
	// refusal returns the error for a refusal by the broker.
	refusal session.Refusal
	// writing is the turn to write. It guards requested and ended.
	writing order.Turn
	// request holds the bytes of the CONNECT packet.
	request []byte
	// maximum is the largest packet to accept in bytes, or 0 for any size.
	maximum uint32
	// requested reports that the CONNECT packet is written.
	requested bool
	// ended reports that nothing else can be written.
	ended bool
}

var (
	// errNoAnswer reports a broker that accepts the network connection and then stays silent.
	errNoAnswer = errors.New("broker did not answer the CONNECT packet")
	// errNeedsTLS reports a broker that answers a connection without TLS with a TLS alert.
	errNeedsTLS = fmt.Errorf("broker expects TLS: %w: TLS alert", packet.ErrMalformed)
)

// NewHandshake returns a handshake that has not begun.
//
// Parameters:
//   - connect: the CONNECT packet.
//   - maximum: the largest packet to accept in bytes, or 0 for any size.
//   - exchanger: runs an enhanced authentication, or nil.
//   - refusal: returns the error for a refusal by the broker.
//
// Returns:
//   - *Handshake: the handshake.
//   - error: the reason why the CONNECT packet cannot be written, or nil.
func NewHandshake(
	connect *packet.Connect, maximum uint32, exchanger *Exchanger, refusal session.Refusal,
) (*Handshake, error) {
	request, err := packet.Append(nil, connect.Version, connect)
	if err != nil {
		return nil, err //nolint:wrapcheck // The error names the packet.
	}

	return &Handshake{
		stream: nil, exchanger: exchanger, connect: connect, refusal: refusal,
		writing: order.NewTurn(), request: request, maximum: maximum, requested: false, ended: false,
	}, nil
}

// IsAnswered reports whether the broker has answered in MQTT.
//
// Returns:
//   - bool: true when it has. It is false after a TLS alert or another protocol.
func (h *Handshake) IsAnswered() bool {
	return h.stream.first != "" && !h.stream.isForeign()
}

// IsRequested reports whether the broker can have the CONNECT packet. The caller waits for the end of
// [Handshake.Run] first.
//
// Returns:
//   - bool: true when the packet is written.
func (h *Handshake) IsRequested() bool {
	return h.requested
}

// Leave ends the connection that the broker has accepted.
//
// It takes up to a second. The broker can be busy sending, and closing at once could destroy the DISCONNECT
// packet before the broker reads it.
func (h *Handshake) Leave() {
	defer h.limit().Stop()

	_, _ = h.stream.conn.Write( //nolint:errcheck // The connection is about to close.
		farewell(h.connect.Version, packet.NormalDisconnection, nil),
	)
	_, _ = io.Copy(io.Discard, h.stream.conn) //nolint:errcheck // The same.
	_ = h.stream.conn.Close()
}

// Run opens the connection. After an error it closes the network connection.
//
// Parameters:
//   - ctx: bounds the handshake.
//   - conn: the network connection.
//
// Returns:
//   - *packet.ConnAck: the packet with which the broker accepted the client.
//   - error: the reason why there is no connection, or nil.
func (h *Handshake) Run(ctx context.Context, conn net.Conn) (*packet.ConnAck, error) {
	h.stream = newStream(conn, h.connect.Version, h.maximum)

	stop := context.AfterFunc(ctx, func() {
		// The broker can have accepted the client a moment ago. It would then publish the will of a client
		// that disappears.
		h.close(farewell(h.connect.Version, packet.NormalDisconnection, nil))
	})

	answer, err := h.converse(ctx)
	if !stop() && err == nil {
		err = &NetworkError{Err: errNoAnswer, EndedUnanswered: false}
	}

	if err != nil {
		h.close(h.stream.lastWords(err))

		return nil, err
	}

	return answer, nil
}

// accept checks the CONNACK packet.
//
// Parameters:
//   - ctx: ends the authentication.
//   - answer: the packet.
//
// Returns:
//   - error: the reason why the connection cannot be used, or nil.
func (h *Handshake) accept(ctx context.Context, answer *packet.ConnAck) error {
	if answer.ReasonCode.IsError() {
		return h.refusal(packet.TypeConnAck, answer.ReasonCode, "", answer.Properties)
	}

	if answer.SessionPresent && h.connect.CleanStart {
		return unexpectedf("session after a clean start")
	}

	if h.exchanger == nil {
		return nil
	}

	err := h.exchanger.check(answer.Properties)
	if err != nil {
		return err
	}

	return h.exchanger.finish(ctx, answer.Properties)
}

// answer answers a challenge of the broker.
//
// Parameters:
//   - ctx: ends the authentication.
//   - challenge: the AUTH packet of the broker.
//
// Returns:
//   - []byte: the bytes of the answer.
//   - error: the reason why there is no answer, or nil.
func (h *Handshake) answer(ctx context.Context, challenge *packet.Auth) ([]byte, error) {
	if h.exchanger == nil {
		return nil, unexpectedf("AUTH packet")
	}

	answer, err := h.exchanger.answer(ctx, challenge)
	if err != nil {
		return nil, err
	}

	encoded, err := packet.Append(nil, h.connect.Version, answer)
	if err != nil {
		return nil, h.exchanger.failure(err)
	}

	return encoded, nil
}

// close ends the handshake and closes the network connection. It takes up to a second when the broker does
// not read.
//
// Parameters:
//   - words: the bytes of a DISCONNECT packet, or none. A broker without the CONNECT packet does not get
//     them, and only the first call writes any.
func (h *Handshake) close(words []byte) {
	defer h.limit().Stop()

	// This cannot take long, because the limit also ends a write that is under way.
	h.writing.Await()
	defer h.writing.Pass()

	if h.requested && !h.ended && len(words) > 0 {
		_, _ = h.stream.conn.Write(words) //nolint:errcheck // The connection is about to close.
	}

	h.ended = true
	_ = h.stream.conn.Close()
}

// converse sends the CONNECT packet and answers the broker until it accepts the client.
//
// Parameters:
//   - ctx: bounds the handshake. Its end closes the network connection.
//
// Returns:
//   - *packet.ConnAck: the packet with which the broker accepted the client.
//   - error: the reason why there is no connection, or nil.
func (h *Handshake) converse(ctx context.Context) (*packet.ConnAck, error) {
	request := h.request

	for {
		err := h.write(ctx, request)
		if err != nil {
			return nil, h.unsent(ctx, err)
		}

		received, err := h.stream.next()
		if err != nil {
			return nil, h.lost(ctx, err)
		}

		switch received := received.(type) {
		case *packet.ConnAck:
			err = h.accept(ctx, received)
			if err != nil {
				return nil, err
			}

			return received, nil
		case *packet.Auth:
			request, err = h.answer(ctx, received)
			if err != nil {
				return nil, err
			}
		default:
			return nil, unexpectedf("%s packet before the CONNACK packet", received.Type())
		}
	}
}

// limit closes the network connection in a second, which ends every read and write.
//
// Returns:
//   - [*time.Timer]: the timer. The caller has to stop it.
func (h *Handshake) limit() *time.Timer {
	return time.AfterFunc(drainTime, func() { _ = h.stream.conn.Close() })
}

// lost describes an error of the connection.
//
// Parameters:
//   - ctx: the context whose end closes the connection.
//   - err: the error.
//
// Returns:
//   - error: the description. The next attempt can succeed, unless the server broke the protocol.
func (h *Handshake) lost(ctx context.Context, err error) error {
	switch {
	case h.stream.first == tlsAlert:
		// The error at hand takes the alert for a CONNECT packet.
		return errNeedsTLS
	case h.stream.isForeign():
		return fmt.Errorf("server does not speak MQTT: %w", err)
	case ctx.Err() != nil:
		return &NetworkError{Err: errNoAnswer, EndedUnanswered: false}
	default:
	}

	described := fmt.Errorf("waiting for the CONNACK packet: %w", err)
	if packet.CodeOf(err) != packet.UnspecifiedError {
		return described
	}

	return &NetworkError{Err: described, EndedUnanswered: h.stream.first == ""}
}

// unsent describes an error of a write.
//
// The broker can refuse the client before it has read the whole packet, and its answer then says more than the error.
// The client waits up to a second for it. The transport can give the reason of the server too, as the error of a read.
//
// Parameters:
//   - ctx: the context whose end closes the connection.
//   - failure: the error of the write.
//
// Returns:
//   - error: the refusal of the broker, or else the description of the reason or of the failed write.
func (h *Handshake) unsent(ctx context.Context, failure error) error {
	limit := h.limit()
	received, err := h.stream.next()
	// After the limit, the client itself has ended the read.
	inTime := limit.Stop()

	answer, ok := received.(*packet.ConnAck)
	if ok && answer.ReasonCode.IsError() {
		return h.accept(ctx, answer)
	}

	if err != nil && inTime && !isBroken(err) && packet.CodeOf(err) == packet.UnspecifiedError {
		failure = err
	}

	return h.lost(ctx, failure)
}

// write writes a packet of the client.
//
// Parameters:
//   - ctx: its end closes the connection.
//   - request: the bytes of the packet.
//
// Returns:
//   - error: the reason why the packet is not written, or nil.
func (h *Handshake) write(ctx context.Context, request []byte) error {
	err := h.writing.Take(ctx)
	if err != nil {
		return err //nolint:wrapcheck // It is the cause of the end of the context.
	}
	defer h.writing.Pass()

	if h.ended {
		return net.ErrClosed
	}

	err = h.stream.write(request)
	if err != nil {
		return err
	}

	h.requested = true
	h.stream.written = h.stream.now()

	return nil
}
