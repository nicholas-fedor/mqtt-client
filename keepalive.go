// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"errors"
	"math"
	"time"
)

// keepAlive decides when to ask the broker for a sign of life, and when to give up on it. Its times
// count from the start of the connection.
type keepAlive struct {
	// interval is how long the client or the broker can be silent before the client asks.
	interval time.Duration
	// timeout is how long the broker can take to react.
	timeout time.Duration
	// lastWrite is when the last write ended.
	lastWrite time.Duration
	// writeDue is when the write that is under way should have ended, or 0.
	writeDue time.Duration
	// pinged is when the client asked, or 0 when the broker has reacted.
	pinged time.Duration
	// asked is when the write that holds the PINGREQ packet of pinged ended, or should have ended.
	asked time.Duration
	// waits reports that the PINGREQ packet of pinged is not written yet.
	waits bool
}

const (
	// pingNumerator and pingDenominator are the share of the keep alive that passes before the client
	// sends a PINGREQ packet. The rest is a margin for the way to the broker.
	pingNumerator, pingDenominator = 3, 4
	// slowestRate is the number of bytes per second that a connection has to carry at least. A slower
	// one counts as dead.
	slowestRate = 4 << 10
	// never is a time that does not pass. It is more than a hundred years, and adding to it does not
	// overflow.
	never time.Duration = math.MaxInt64 / 2
)

// errSilent reports a broker that does not react.
var errSilent = errors.New("broker does not react")

// newKeepAlive returns the keep alive of a connection.
//
// Parameters:
//   - lastWrite: when the client last wrote.
//   - longest: the longest time that the client can be silent, or 0 for any time.
//   - timeout: how long the broker can take to react.
//
// Returns:
//   - keepAlive: the keep alive.
func newKeepAlive(lastWrite, longest, timeout time.Duration) keepAlive {
	interval := longest * pingNumerator / pingDenominator
	if longest == 0 {
		interval = never
	}

	return keepAlive{
		interval: interval, timeout: timeout, lastWrite: lastWrite, writeDue: 0, pinged: 0, asked: 0, waits: false,
	}
}

// next tells what to do and when to call again.
//
// Parameters:
//   - now: the time.
//   - arrival: when the last bytes of the broker arrived.
//
// Returns:
//   - bool: true when the client has to send a PINGREQ packet.
//   - [time.Duration]: how long to wait until the next call. It is 0 when the broker did not react in
//     time.
func (k *keepAlive) next(now, arrival time.Duration) (bool, time.Duration) {
	if arrival >= k.pinged {
		k.pinged = 0
	}

	// The broker needs a packet from time to time, also from a client that still waits for a reaction.
	due := k.lastWrite + k.interval
	if k.pinged == 0 {
		due = min(due, arrival+k.interval)
	}

	ping := now >= due
	if ping {
		due = now + k.interval

		if k.pinged == 0 {
			k.pinged = now
			k.waits = true
		}
	}

	if k.pinged != 0 {
		// The PINGREQ packet can wait behind a large message that takes its time, also in the same write.
		due = min(due, max(k.pinged, k.asked, k.writeDue)+k.timeout)
	}

	return ping, max(0, due-now)
}

// patience returns how long the broker can take to read what is under way and then react.
//
// Parameters:
//   - now: the time.
//
// Returns:
//   - [time.Duration]: the time from now.
func (k *keepAlive) patience(now time.Duration) time.Duration {
	return max(0, k.writeDue-now) + k.timeout
}

// writing notes the start of a write.
//
// Parameters:
//   - now: the time.
//   - size: the number of bytes.
func (k *keepAlive) writing(now time.Duration, size int) {
	k.writeDue = now + time.Duration(size)*time.Second/slowestRate

	if k.waits {
		k.pinged = now
		k.asked = k.writeDue
		k.waits = false
	}
}

// wrote notes the end of a write.
//
// Parameters:
//   - now: the time.
func (k *keepAlive) wrote(now time.Duration) {
	if k.asked == k.writeDue {
		k.asked = now
	}

	k.lastWrite = now
	k.writeDue = 0
}
