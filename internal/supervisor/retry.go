// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"errors"
	"math/rand/v2"
	"time"

	"github.com/nicholas-fedor/mqtt-client/internal/link"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// attemptError is the error of an attempt to connect that wraps the lost connection of another client, such as one that
// supplies the credentials. This type tells it from the lost connection of the client itself.
type attemptError struct {
	// err is the error.
	err error
}

const (
	// firstDelay is the longest wait after the first failure. It doubles with each further one.
	firstDelay = time.Second
	// maxDelay is the longest wait between two attempts to connect.
	maxDelay = time.Minute
	// maxDoublings is how many times the wait can double before it is too long.
	maxDoublings = 6
	// steadyTime is how long a connection has to last to show that the failures before it are over.
	steadyTime = time.Minute
)

// Error describes the error.
//
// Returns:
//   - string: the text of the error that it holds.
func (a *attemptError) Error() string {
	return a.err.Error()
}

// Unwrap returns the error that it holds.
//
// Returns:
//   - error: the error.
func (a *attemptError) Unwrap() error {
	return a.err
}

// Backoff is the retry policy of a client that has none of its own. A random part keeps many clients from coming back
// at the same time.
//
// Parameters:
//   - failures: the number of failures in a row, from 1.
//
// Returns:
//   - [time.Duration]: the wait, which is between half a second and a minute.
//   - bool: true.
func Backoff(failures int, _ error) (time.Duration, bool) {
	longest := min(firstDelay<<min(failures-1, maxDoublings), maxDelay)

	return longest - rand.N(longest/2), true //nolint:gosec,mnd // It is up to half of the time, and no secret.
}

// IsTemporary reports whether the failure of a client can go away on its own.
//
// Parameters:
//   - failure: the error of an attempt to connect, or the reason why a connection ended.
//   - inspect: tells a refusal by the broker from other errors.
//
// Returns:
//   - bool: true for an error of the network and for a broker that is too busy. It is also true for a lost connection,
//     unless another client has taken over.
func IsTemporary(failure error, inspect Inspect) bool {
	// The broker had accepted the client, so the reason code of a lost connection does not rule out another one.
	if isLoss(failure) {
		return !isTakeover(failure, inspect)
	}

	network, unreached := errors.AsType[*link.NetworkError](failure)
	_, code, refused := inspect(failure)

	// The error of a dial function can hold a refusal by another broker. Its method Permanent goes first.
	if !refused || unreached && network.Decides() {
		return unreached && !network.IsFinal()
	}

	switch code {
	case packet.ServerUnavailable, packet.ServerBusy, packet.QuotaExceeded, packet.ConnectionRateExceeded:
		return true
	default:
		return false
	}
}

// isLoss reports whether a failure is the lost connection of the client itself.
//
// Parameters:
//   - failure: the error of an attempt to connect, or the reason why a connection ended.
//
// Returns:
//   - bool: true when it is. The lost connection of another client inside the error of an attempt is none.
func isLoss(failure error) bool {
	attempt, attempted := errors.AsType[*attemptError](failure)
	if !attempted {
		return errors.Is(failure, link.ErrConnectionLost)
	}

	// The outer error decides. A loss can hold a failed attempt when the connection runs through another client.
	loss, ended := errors.AsType[*link.LostError](failure)

	return ended && errors.Is(loss, attempt)
}

// isTakeover reports whether another client with the same client identifier has taken the place of this one.
//
// Parameters:
//   - reason: why the connection ended.
//   - inspect: tells a refusal by the broker from other errors.
//
// Returns:
//   - bool: true when it has. The two would throw each other off in turn if this one came back. The takeover of another
//     client, over which this one connects or gets its credentials, is none.
func isTakeover(reason error, inspect Inspect) bool {
	if !isLoss(reason) {
		return false
	}

	// A lost connection inside the loss is that of another client.
	loss, ok := errors.AsType[*link.LostError](reason)
	if ok && errors.Is(loss.Err, link.ErrConnectionLost) {
		return false
	}

	kind, code, refused := inspect(reason)

	return refused && kind == packet.TypeDisconnect && code == packet.SessionTakenOver
}
