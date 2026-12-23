// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"errors"
	"fmt"
)

// The errors of this package. Those that [Reader.Read] and [Append] return wrap one of them.
var (
	// ErrMalformed reports bytes that do not form a packet of the version.
	ErrMalformed = errors.New("malformed packet")
	// ErrProtocol reports a well-formed packet that breaks a rule of the protocol.
	ErrProtocol = errors.New("protocol error")
	// ErrTooLarge reports a packet above a size limit.
	ErrTooLarge = errors.New("packet too large")
	// ErrTopicAlias reports a topic alias of 0, above the maximum, or without a topic.
	ErrTopicAlias = errors.New("topic alias invalid")
	// ErrReceiveMaximum reports more unacknowledged messages than the receiver allows.
	ErrReceiveMaximum = errors.New("receive maximum exceeded")
	// ErrVersion reports a CONNECT packet of a version other than 5.0 and 3.1.1.
	ErrVersion = errors.New("unsupported protocol version")
	// ErrUnsupported reports something that the version of the connection, or the server, does not have.
	ErrUnsupported = errors.New("not supported")
)

// CodeOf returns the reason code that reports an error to the other side.
//
// Parameters:
//   - err: an error of this package, or one that wraps it.
//
// Returns:
//   - ReasonCode: the code for a DISCONNECT or CONNACK packet. Any other error gives
//     [UnspecifiedError].
func CodeOf(err error) ReasonCode {
	codes := []struct {
		err  error
		code ReasonCode
	}{
		{ErrMalformed, MalformedPacket},
		{ErrProtocol, ProtocolError},
		{ErrTooLarge, PacketTooLarge},
		{ErrTopicAlias, TopicAliasInvalid},
		{ErrReceiveMaximum, ReceiveMaximumExceeded},
		{ErrVersion, UnsupportedProtocolVersion},
	}

	for _, entry := range codes {
		if errors.Is(err, entry.err) {
			return entry.code
		}
	}

	return UnspecifiedError
}

// malformedf returns an [ErrMalformed] with a detail.
//
// Parameters:
//   - format: the format of the detail.
//   - args: the values of the format.
//
// Returns:
//   - error: the error.
func malformedf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrMalformed, fmt.Sprintf(format, args...))
}

// protocolf returns an [ErrProtocol] with a detail.
//
// Parameters:
//   - format: the format of the detail.
//   - args: the values of the format.
//
// Returns:
//   - error: the error.
func protocolf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrProtocol, fmt.Sprintf(format, args...))
}

// needsV5 returns an [ErrUnsupported] for something that only MQTT 5.0 has.
//
// Parameters:
//   - what: the thing that 3.1.1 does not have.
//
// Returns:
//   - error: the error.
func needsV5(what string) error {
	return fmt.Errorf("%w by MQTT 3.1.1: %s", ErrUnsupported, what)
}
