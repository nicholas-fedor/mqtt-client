// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package link

import (
	"errors"
	"fmt"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// permanentError is an error of a dial function that says whether another attempt can succeed.
type permanentError interface {
	error
	// Permanent reports whether every further attempt fails in the same way.
	Permanent() bool
}

// LostError is the end of a connection for another reason than a request of the application. It is an
// [ErrConnectionLost].
type LostError struct {
	// Err is the reason.
	Err error
}

// NetworkError is an error of the network or of the dial function, or a broker that does not answer. As a rule, the
// next attempt to connect can succeed without a change by anyone.
type NetworkError struct {
	// Err is the error.
	Err error
	// EndedUnanswered reports that the connection broke off before the broker sent a byte.
	EndedUnanswered bool
}

// reportedError is an error with the reason code that the broker gets for it. An error of the packet package
// has one without this.
type reportedError struct {
	// err is the error.
	err error
	// code is the reason code for the broker.
	code packet.ReasonCode
}

// The reasons for the end of a connection.
var (
	// ErrClosed reports that the application asked for the end.
	ErrClosed = errors.New("client is closed")
	// ErrConnectionLost reports that the connection ended for another reason, which the error wraps too.
	ErrConnectionLost = errors.New("connection lost")
)

// IsPlainClose reports whether the application asked for the end, as opposed to an error.
//
// Parameters:
//   - reason: why the client or the connection ended.
//
// Returns:
//   - bool: true for the bare [ErrClosed]. An error that wraps it, such as one of another client, is a
//     failure.
func IsPlainClose(reason error) bool {
	return reason == ErrClosed //nolint:errorlint,err113 // Only the bare error says that there is no failure.
}

// Error describes the error.
//
// Returns:
//   - string: the text of [ErrConnectionLost] and of the reason.
func (l *LostError) Error() string {
	return ErrConnectionLost.Error() + ": " + l.Err.Error()
}

// Unwrap returns the errors that it stands for.
//
// Returns:
//   - []error: [ErrConnectionLost] and the reason.
func (l *LostError) Unwrap() []error {
	return []error{ErrConnectionLost, l.Err}
}

// Decides reports whether the error of the dial function says itself if another attempt is of any use.
//
// Returns:
//   - bool: whether it has a method Permanent.
func (n *NetworkError) Decides() bool {
	_, ok := errors.AsType[permanentError](n.Err)

	return ok
}

// Error describes the error.
//
// Returns:
//   - string: the text of the error that it holds.
func (n *NetworkError) Error() string {
	return n.Err.Error()
}

// IsFinal reports whether another attempt to open the network connection is of no use.
//
// Returns:
//   - bool: what the error of the dial function says. When it says nothing, true if TLS failed because the broker and
//     the client do not fit.
func (n *NetworkError) IsFinal() bool {
	if permanent, ok := errors.AsType[permanentError](n.Err); ok {
		return permanent.Permanent()
	}

	return isMismatch(n.Err)
}

// Unwrap returns the error that it holds.
//
// Returns:
//   - error: the error.
func (n *NetworkError) Unwrap() error {
	return n.Err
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

// origin returns the error that broke a connection.
//
// A write often fails because the broker has just ended the connection. The next read can then get to the reason of the
// broker, such as a TLS alert.
//
// Parameters:
//   - write: the error of the last write, or nil.
//   - read: the error of the read after it, or nil.
//
// Returns:
//   - error: the error of the read, unless the write failed and the read says only that the connection broke.
func origin(write, read error) error {
	if write != nil && (read == nil || isBroken(read)) {
		return write
	}

	return read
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
