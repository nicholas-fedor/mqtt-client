// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"errors"
	"fmt"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// oversizeError is the error of a request that is too large to send.
type oversizeError struct {
	// error is the error of its packet. Its text is the text of this error.
	error
}

// ErrRequestTooLarge reports a message, or a request to subscribe or unsubscribe, that is too large to send.
//
// It is a [packet.ErrTooLarge] too.
var ErrRequestTooLarge = fmt.Errorf("request: %w", packet.ErrTooLarge)

// RequestError returns the error of a packet that a call asked to send.
//
// An acknowledgement of the client or a packet of the broker can be too large as well. That ends the connection, and a
// call that waits gets the reason. The caller of this function therefore has to know that the packet is that of the
// call.
//
// Parameters:
//   - failure: the reason why the packet cannot be sent, or nil.
//
// Returns:
//   - error: the same error with the same text. It is an [ErrRequestTooLarge] too when the packet is too large.
func RequestError(failure error) error {
	if errors.Is(failure, packet.ErrTooLarge) {
		return &oversizeError{error: failure}
	}

	return failure
}

// Unwrap returns the errors that it stands for.
//
// Returns:
//   - []error: [ErrRequestTooLarge] and the error of the packet.
func (o *oversizeError) Unwrap() []error {
	return []error{ErrRequestTooLarge, o.error}
}
