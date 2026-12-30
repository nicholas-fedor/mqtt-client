// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/nicholas-fedor/mqtt-client/internal/link"
	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Config holds what it takes to open the connections of a client.
type Config struct {
	// Authenticator runs an enhanced authentication, or is nil.
	Authenticator link.Authenticator
	// Session gets the reason why there is no connection, and tells what can be resumed.
	Session *session.Session
	// Dial opens the network connection. It is nil for TCP.
	Dial func(ctx context.Context, network, address string) (net.Conn, error)
	// TLS is the configuration of TLS with the name of the server, or nil for a connection without TLS.
	TLS *tls.Config
	// Prepare gets the credentials for an attempt and returns the function that makes its CONNECT packets. The packets
	// have properties. The client identifier of a packet is empty when the broker is to choose.
	Prepare func(ctx context.Context) (func(request Request) *packet.Connect, error)
	// Refusal returns the error for a refusal by the broker.
	Refusal session.Refusal
	// Inspect tells a refusal by the broker from other errors.
	Inspect Inspect
	// Report takes an error that no call returns. It must not wait.
	Report func(failure error)
	// Retry decides whether there is another attempt after a number of failures in a row, and how long to wait.
	Retry func(failures int, failure error) (time.Duration, bool)
	// Address is the host and the port of the broker.
	Address string
	// Versions holds the versions that the client can use, with the preferred one first.
	Versions []packet.Version
	// Timeout limits each attempt.
	Timeout time.Duration
	// MaximumPacketSize is the largest packet to accept in bytes, or 0 for any size.
	MaximumPacketSize uint32
	// Lasting reports that the session outlives a connection.
	Lasting bool
	// AdoptSession lets the client go on with a session that it does not know.
	AdoptSession bool
}

// Inspect returns the type of the packet and the reason code of a refusal by the broker, also of one that another error
// wraps. It returns false for every other error.
type Inspect func(failure error) (packet.Type, packet.ReasonCode, bool)

// Request says what a CONNECT packet is for.
type Request struct {
	// ClientID is the client identifier, or empty while nobody has chosen one.
	ClientID string
	// Version is the version of the connection.
	Version packet.Version
	// Discard reports that the connection only has the broker discard the session. It makes a clean start and has no
	// will.
	Discard bool
}

// Admission is a connection on which the broker has accepted the client.
type Admission struct {
	// Handshake is the handshake, which has succeeded.
	Handshake *link.Handshake
	// Connect is the packet of the client.
	Connect *packet.Connect
	// Answer is the packet with which the broker accepted the client.
	Answer *packet.ConnAck
	// ClientID is the client identifier that the broker uses.
	ClientID string
}

// opener opens the connections of a client. Only one goroutine at a time can use it.
type opener struct {
	// exchanger runs the enhanced authentications, or is nil.
	exchanger *link.Exchanger
	// clientID is the client identifier, or empty while nobody has chosen one.
	clientID string
	// config holds the values and functions of the client.
	config Config
	// failures counts the failures in a row to connect or to stay connected.
	failures int
	// version is the version of the last connection, or 0.
	version packet.Version
	// portFits reports that the broker has answered in MQTT or finished a TLS handshake, so the TLS setting is right.
	portFits bool
	// visiting reports that a connection only has the broker discard the session. It has done that once it is open.
	visiting bool
}

// newOpener returns the opener of a client that has not been connected yet.
//
// Parameters:
//   - config: the values and functions of the client.
//   - clientID: the client identifier, or empty while nobody has chosen one.
//
// Returns:
//   - *opener: the opener.
func newOpener(config Config, clientID string) *opener {
	opening := &opener{
		exchanger: nil, clientID: clientID, config: config, failures: 0, version: 0, portFits: false,
		visiting: false,
	}

	if config.Authenticator != nil {
		opening.exchanger = link.NewExchanger(config.Authenticator)
	}

	return opening
}

// discard has the broker discard the session, if the client can have one. It opens a connection for that.
//
// Parameters:
//   - ctx: bounds the call.
//
// Returns:
//   - error: the reason why there was no such connection, or nil.
func (o *opener) discard(ctx context.Context) error {
	if !o.config.Lasting || o.clientID == "" {
		return nil
	}

	o.visiting = true

	defer func() { o.visiting = false }()

	visit, err := o.reach(ctx)
	if err != nil {
		return err
	}

	visit.Handshake.Leave()

	return nil
}

// establish opens a connection in the time for one attempt.
//
// Parameters:
//   - ctx: bounds the attempt too. It also ends with the client.
//
// Returns:
//   - *Admission: the connection.
//   - error: the reason why there is no connection, or nil. After the end of the context it wraps the
//     cause of that end too.
func (o *opener) establish(ctx context.Context) (*Admission, error) {
	timeout := o.config.Timeout

	ctx, stop := context.WithTimeoutCause(
		ctx, timeout, fmt.Errorf("no connection after %s: %w", timeout, os.ErrDeadlineExceeded),
	)
	defer stop()

	opened, err := o.negotiate(ctx)
	if err == nil {
		o.clientID = opened.ClientID
		o.version = opened.Connect.Version

		return opened, nil
	}

	if ctx.Err() != nil {
		err = fmt.Errorf("%w: %w", context.Cause(ctx), err)
	}

	if errors.Is(err, link.ErrConnectionLost) {
		err = &attemptError{err: err}
	}

	o.config.Session.Fail(err)

	return nil, err
}

// flush stores what the application has acknowledged, and reports an error of the store.
func (o *opener) flush() {
	err := o.config.Session.Flush()
	if err != nil {
		o.config.Report(err)
	}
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
		case <-o.config.Session.Woken():
			o.flush()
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
//   - *Admission: the connection.
//   - error: the reason why there is no connection, or nil.
func (o *opener) reach(ctx context.Context) (*Admission, error) {
	for o.failures = 0; ; {
		opened, failure := o.establish(ctx)
		if failure == nil {
			return opened, nil
		}

		if ctx.Err() != nil || !IsTemporary(failure, o.config.Inspect) {
			return nil, failure
		}

		wait, again := o.retry(failure)
		if !again {
			return nil, failure
		}

		o.config.Report(failure)

		err := o.pause(ctx, wait)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", err, failure)
		}
	}
}

// reopen opens the next connection after the end of one. It tries again after every error, because the broker has
// accepted the client before.
//
// Parameters:
//   - ctx: ends with the client.
//   - reason: why the last connection ended.
//   - lasted: how long the last connection lasted. After a minute the failures before it are over.
//
// Returns:
//   - *Admission: the connection.
//   - error: the last failure when there is no other attempt, the cause of the end of the context, or nil.
func (o *opener) reopen(ctx context.Context, reason error, lasted time.Duration) (*Admission, error) {
	if lasted >= steadyTime {
		o.failures = 0
	}

	for ctx.Err() == nil {
		wait, again := o.retry(reason)
		if !again {
			return nil, reason
		}

		err := o.pause(ctx, wait)
		if err != nil {
			return nil, err
		}

		opened, err := o.establish(ctx)
		if err == nil {
			return opened, nil
		}

		if ctx.Err() == nil {
			o.config.Report(err)
		}

		reason = err
	}

	return nil, context.Cause(ctx)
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

	if isTakeover(failure, o.config.Inspect) {
		return 0, false
	}

	return o.config.Retry(o.failures, failure)
}
