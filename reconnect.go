// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// permanentError is an error of a dial function that says whether another attempt can succeed.
type permanentError interface {
	error
	// Permanent reports whether every further attempt fails in the same way.
	Permanent() bool
}

// networkError is an error of the network or of the dial function, or a broker that does not answer. As a rule, the
// next attempt to connect can succeed without a change by anyone.
type networkError struct {
	// err is the error.
	err error
	// endedUnanswered reports that the connection broke off before the broker sent a byte.
	endedUnanswered bool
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

// NoRetry is the [Config.Retry] that never tries again. A lost connection then stops the client.
//
// Returns:
//   - [time.Duration]: 0.
//   - bool: false.
func NoRetry(int, error) (time.Duration, bool) {
	return 0, false
}

// backoff is the default of [Config.Retry]. A random part keeps many clients from coming back at the same
// time.
//
// Parameters:
//   - failures: the number of failures in a row, from 1.
//
// Returns:
//   - [time.Duration]: the wait, which is between half a second and a minute.
//   - bool: true.
func backoff(failures int, _ error) (time.Duration, bool) {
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
func isPassing(failure error) bool {
	refusal, refused := errors.AsType[*ReasonError](failure)
	if !refused {
		_, network := errors.AsType[*networkError](failure)

		return network && !isFinal(failure)
	}

	switch refusal.Code {
	case packet.ServerUnavailable, packet.ServerBusy, packet.QuotaExceeded, packet.ConnectionRateExceeded:
		return true
	default:
		return false
	}
}

// isFinal reports whether another attempt to open the network connection is of no use.
//
// Parameters:
//   - failure: the error.
//
// Returns:
//   - bool: what the error of the dial function says. When it says nothing, true if TLS failed because the broker and
//     the client do not fit.
func isFinal(failure error) bool {
	if permanent, ok := errors.AsType[permanentError](failure); ok {
		return permanent.Permanent()
	}

	return isMismatch(failure)
}

// isTakeover reports whether another client with the same client identifier has taken the place of this one.
//
// Parameters:
//   - reason: why the connection ended.
//
// Returns:
//   - bool: true when it has. The two would throw each other off in turn if this one came back.
func isTakeover(reason error) bool {
	refusal, ok := errors.AsType[*ReasonError](reason)

	return ok && refusal.Packet == packet.TypeDisconnect && refusal.Code == packet.SessionTakenOver
}

// Error describes the error.
//
// Returns:
//   - string: the text of the error that it holds.
func (n *networkError) Error() string {
	return n.err.Error()
}

// Unwrap returns the error that it holds.
//
// Returns:
//   - error: the error.
func (n *networkError) Unwrap() error {
	return n.err
}

// pause waits before the next attempt to connect. It stores what the application acknowledges in the meantime.
//
// Parameters:
//   - ctx: ends the wait early.
//   - wait: the time to wait.
//
// Returns:
//   - error: the cause of the end of the context, or nil.
func (o *opener) pause(ctx context.Context, wait time.Duration) error {
	timer := time.NewTimer(wait)
	defer timer.Stop()

	for {
		select {
		case <-o.session.Woken():
			err := o.session.Flush()
			if err != nil {
				o.report(err)
			}
		case <-timer.C:
			return nil
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
}

// reach opens a connection. It tries again after an error that can go away on its own.
//
// Parameters:
//   - ctx: bounds all attempts. It also ends with the client.
//
// Returns:
//   - *handshake: the connection, which the broker has accepted.
//   - error: the reason why there is no connection, or nil.
func (o *opener) reach(ctx context.Context) (*handshake, error) {
	for o.failures = 0; ; {
		opened, failure := o.establish(ctx)
		if failure == nil {
			return opened, nil
		}

		if ctx.Err() != nil || !isPassing(failure) {
			return nil, failure
		}

		wait, again := o.retry(failure)
		if !again {
			return nil, failure
		}

		o.report(failure)

		err := o.pause(ctx, wait)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", err, failure)
		}
	}
}

// retry counts a failure and decides whether there is another attempt to connect.
//
// Parameters:
//   - failure: why the last attempt failed or the last connection ended.
//
// Returns:
//   - [time.Duration]: the wait before the attempt.
//   - bool: false when there is no other attempt.
func (o *opener) retry(failure error) (time.Duration, bool) {
	o.failures++

	if isTakeover(failure) {
		return 0, false
	}

	return o.config.Retry(o.failures, failure)
}

// reopen puts the next connection to use after the end of one. It tries again after every error, because the broker
// has accepted the client before.
//
// Parameters:
//   - failure: why the last connection ended.
//
// Returns:
//   - *transport: the connection. It is nil when the client has to stop.
func (c *Client) reopen(failure error) *transport {
	for c.life.Err() == nil {
		wait, again := c.opener.retry(failure)
		if !again {
			c.stop(fmt.Errorf("%w: %w", ErrClosed, failure))

			return nil
		}

		if c.opener.pause(c.life, wait) != nil {
			return nil
		}

		opened, err := c.opener.establish(c.life)
		if err == nil {
			return c.use(opened)
		}

		if c.life.Err() == nil {
			c.report(err)
		}

		failure = err
	}

	return nil
}

// run keeps the client connected until it stops.
//
// Parameters:
//   - transport: the first connection, which is in use already.
func (c *Client) run(transport *transport) {
	defer c.rest()

	for transport != nil {
		begin := time.Now()
		reason := transport.run()

		c.lose(reason)

		if time.Since(begin) >= steadyTime {
			c.opener.failures = 0
		}

		transport = c.reopen(reason)
	}

	// The application can have acknowledged messages since the last connection.
	err := c.session.Flush()
	if err != nil {
		c.report(err)
	}
}
