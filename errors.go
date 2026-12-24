// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"cmp"
	"errors"
	"fmt"

	"github.com/nicholas-fedor/mqtt-client/internal/errtext"
	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// ReasonError is a refusal by the broker, or the reason why it ended the connection.
type ReasonError struct {
	// Subject is the topic or the topic filter that was refused. It is empty when the refusal concerns
	// the connection.
	Subject string
	// Reason is the explanation of the broker. It can be empty, and 3.1.1 has none. It can hold line breaks and
	// control characters.
	Reason string
	// ServerReference names another server to use. It can be empty.
	ServerReference string
	// UserProperties holds the user properties of the packet.
	UserProperties []UserProperty
	// Packet is the type of the packet that carried the refusal.
	Packet packet.Type
	// Code is the reason code. A return code of 3.1.1 becomes the reason code that means the same.
	Code ReasonCode
}

// reportedError is an error with the reason code that the broker gets for it. An error of the packet package
// has one without this.
type reportedError struct {
	// err is the error.
	err error
	// code is the reason code for the broker.
	code ReasonCode
}

// The errors of the client. An error that a method returns can wrap more than one of them.
var (
	// ErrConfig reports a configuration that cannot work.
	ErrConfig = errors.New("invalid configuration")
	// ErrClosed reports that the client was disconnected or has stopped. [Client.Err] tells why.
	ErrClosed = errors.New("client is closed")
	// ErrConnectionLost reports that the connection ended before the broker answered.
	ErrConnectionLost = errors.New("connection lost")
	// ErrUnconfirmed reports a message that was sent and not acknowledged. The broker may have it.
	ErrUnconfirmed = session.ErrUnconfirmed
	// ErrSessionLost reports a message whose session the broker has lost. It is an [ErrUnconfirmed] too.
	ErrSessionLost = session.ErrLost
	// ErrExpired reports a message that expired before it was sent.
	ErrExpired = session.ErrExpired
	// ErrDropped reports a received message that nobody handled. Only [Config.OnError] gets it, and not for
	// each message. [Client.Dropped] counts them.
	ErrDropped = errors.New("message dropped")
	// ErrUnsupported reports something that the broker or the version of the connection does not have.
	ErrUnsupported = packet.ErrUnsupported
	// ErrTooLarge reports a packet above the size limit of its receiver.
	ErrTooLarge = packet.ErrTooLarge
)

// Error describes the refusal.
//
// Returns:
//   - string: what was refused, the reason code and the explanation of the broker. It is on one line, with up to 500
//     characters of each text in quotes.
func (e *ReasonError) Error() string {
	var text string

	switch e.Packet {
	case packet.TypeConnAck:
		text = "broker refused the connection"
	case packet.TypeDisconnect:
		text = "broker ended the connection"
	case packet.TypeSubAck:
		text = "broker refused the subscription to " + errtext.Quote(e.Subject)
	case packet.TypeUnsubAck:
		text = "broker refused to end the subscription to " + errtext.Quote(e.Subject)
	default:
		text = "broker refused the message for " + errtext.Quote(e.Subject)
	}

	text += ": " + e.Code.String()

	if e.Reason != "" {
		text += ": " + errtext.Quote(e.Reason)
	}

	if e.ServerReference != "" {
		text += ", use " + errtext.Quote(e.ServerReference)
	}

	return text
}

// isPlainClose reports whether the application asked for the end, as opposed to an error.
//
// Parameters:
//   - reason: why the client or the connection ended.
//
// Returns:
//   - bool: true for the bare [ErrClosed]. An error that wraps it, such as one of another client, is a
//     failure.
func isPlainClose(reason error) bool {
	return reason == ErrClosed //nolint:errorlint,err113 // Only the bare error says that there is no failure.
}

// newReasonError returns the [ReasonError] of a packet.
//
// Parameters:
//   - kind: the type of the packet.
//   - code: the reason code.
//   - subject: the topic or the topic filter, or empty.
//   - properties: the properties of the packet, or nil.
//
// Returns:
//   - error: the error.
func newReasonError(kind packet.Type, code ReasonCode, subject string, properties *packet.Properties) error {
	properties = cmp.Or(properties, new(packet.Properties))

	return &ReasonError{
		Subject: subject, Reason: properties.ReasonString, ServerReference: properties.ServerReference,
		UserProperties: properties.UserProperties, Packet: kind, Code: code,
	}
}

// Error describes the error.
//
// Returns:
//   - string: the text of the error that it holds.
func (r *reportedError) Error() string {
	return r.err.Error()
}

// Unwrap returns the error that it holds.
//
// Returns:
//   - error: the error.
func (r *reportedError) Unwrap() error {
	return r.err
}

// unexpectedf returns a [packet.ErrProtocol] for something that the broker must not send.
//
// Parameters:
//   - format: the format of what the broker sent.
//   - args: the values of the format.
//
// Returns:
//   - error: the error.
func unexpectedf(format string, args ...any) error {
	return fmt.Errorf("%w: unexpected %s", packet.ErrProtocol, fmt.Sprintf(format, args...))
}
