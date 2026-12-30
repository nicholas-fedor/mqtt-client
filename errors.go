// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"cmp"
	"errors"

	"github.com/nicholas-fedor/mqtt-client/internal/errtext"
	"github.com/nicholas-fedor/mqtt-client/internal/inbox"
	"github.com/nicholas-fedor/mqtt-client/internal/link"
	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/internal/supervisor"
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

// The errors of the client. An error that a method returns can wrap more than one of them.
var (
	// ErrConfig reports a configuration that cannot work.
	ErrConfig = errors.New("invalid configuration")
	// ErrClosed reports that the client was disconnected or has stopped. [Client.Err] tells why.
	ErrClosed = link.ErrClosed
	// ErrConnectionLost reports that the connection ended before the broker answered.
	ErrConnectionLost = link.ErrConnectionLost
	// ErrUnconfirmed reports a message that was sent and not acknowledged. The broker may have it.
	ErrUnconfirmed = session.ErrUnconfirmed
	// ErrSessionLost reports a message whose session the broker has lost. It is an [ErrUnconfirmed] too.
	ErrSessionLost = session.ErrLost
	// ErrExpired reports a message that expired before it was sent.
	ErrExpired = session.ErrExpired
	// ErrDropped reports a received message that nobody handled. Only [Config.OnError] gets it, and not for
	// each message. [Client.Dropped] counts them.
	ErrDropped = inbox.ErrDropped
	// ErrUnsupported reports something that the broker or the version of the connection does not have.
	ErrUnsupported = packet.ErrUnsupported
	// ErrTooLarge reports a packet above the size limit of its receiver.
	//
	// The connection ends when a packet of the broker is above [Config.MaximumPacketSize], and a call that waits can
	// return that too.
	ErrTooLarge = packet.ErrTooLarge
	// ErrRequestTooLarge reports a message, or a request to subscribe or unsubscribe, that is too large to send.
	//
	// As a rule, it is above the limit of the broker. It is an [ErrTooLarge] too.
	ErrRequestTooLarge = session.ErrRequestTooLarge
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

// IsTemporary reports whether a failure of the client can go away on its own. The first [Client.Connect] tries again
// after such an error. A [Config.Retry] function can use it to do the same later.
//
// It is true for these failures:
//   - An error of the network, or a broker that does not answer.
//   - A refusal because the broker is too busy.
//   - A lost connection, whatever the reason code. The exception is another client that has taken over the session.
//
// It is false for every other error. Examples are a wrong password, a certificate that does not check out and an error
// of [Config.Dial] whose method Permanent returns true.
//
// Parameters:
//   - err: the error that Retry gets, or one that wraps it.
//
// Returns:
//   - bool: true when it can.
func IsTemporary(err error) bool {
	return supervisor.IsTemporary(err, inspectRefusal)
}

// inspectRefusal returns what the reaction to a refusal by the broker depends on.
//
// Parameters:
//   - failure: any error.
//
// Returns:
//   - packet.Type: the type of the packet with the refusal.
//   - ReasonCode: the reason code.
//   - bool: false when the error has no [ReasonError].
func inspectRefusal(failure error) (packet.Type, ReasonCode, bool) {
	refusal, ok := errors.AsType[*ReasonError](failure)
	if !ok {
		return 0, 0, false
	}

	return refusal.Packet, refusal.Code, true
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
