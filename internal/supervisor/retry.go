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

// isPassing reports whether an error of an attempt to connect can go away on its own.
//
// Parameters:
//   - failure: the error.
//
// Returns:
//   - bool: true for an error of the network and for a broker that is too busy.
func (o *Opener) isPassing(failure error) bool {
	_, code, refused := o.config.Inspect(failure)
	if !refused {
		network, ok := errors.AsType[*link.NetworkError](failure)

		return ok && !network.IsFinal()
	}

	switch code {
	case packet.ServerUnavailable, packet.ServerBusy, packet.QuotaExceeded, packet.ConnectionRateExceeded:
		return true
	default:
		return false
	}
}

// isTakeover reports whether another client with the same client identifier has taken the place of this one.
//
// Parameters:
//   - reason: why the connection ended.
//
// Returns:
//   - bool: true when it has. The two would throw each other off in turn if this one came back.
func (o *Opener) isTakeover(reason error) bool {
	kind, code, refused := o.config.Inspect(reason)

	return refused && kind == packet.TypeDisconnect && code == packet.SessionTakenOver
}
