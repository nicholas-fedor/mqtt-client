// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"

	"github.com/nicholas-fedor/mqtt-client/internal/link"
	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// opener opens the connections of a client. Only the one that is busy with the client uses it.
type opener struct {
	// config is the configuration with its defaults.
	config *Config
	// exchanger runs the enhanced authentications, or is nil. Any goroutine can use it.
	exchanger *link.Exchanger
	// session gets the reason why there is no connection, and tells what can be resumed.
	session *session.Session
	// report takes an error that no call returns. It must not wait.
	report func(failure error)
	// clientID is the client identifier, or empty while nobody has chosen one.
	clientID string
	// failures counts the failures in a row to connect or to stay connected.
	failures int
	// version is the version of the last connection, or 0.
	version Version
	// portFits reports that the broker has answered in MQTT or finished a TLS handshake, so the TLS setting is right.
	portFits bool
}

// admission is a connection on which the broker has accepted the client.
type admission struct {
	// handshake is the handshake, which has succeeded.
	handshake *link.Handshake
	// terms holds what the session has to know about the connection.
	terms session.Terms
	// info describes the connection.
	info Connection
}

// errUnknownSession reports a session at the broker that the client knows nothing about.
var errUnknownSession = errors.New("broker resumed a session that the client does not know")

// newOpener returns the opener of a client that has not been connected yet.
//
// Parameters:
//   - config: the configuration with its defaults.
//   - shared: the session of the client.
//   - report: takes an error that no call returns. It must not wait.
//
// Returns:
//   - *opener: the opener.
func newOpener(config *Config, shared *session.Session, report func(failure error)) *opener {
	opener := &opener{
		config: config, exchanger: nil, session: shared, report: report, clientID: config.ClientID, failures: 0,
		version: 0, portFits: false,
	}

	if config.Authenticator != nil {
		opener.exchanger = link.NewExchanger(config.Authenticator)
	}

	return opener
}

// canResume reports whether the client can go on with a session of the broker.
//
// Returns:
//   - bool: true when the client has state for the session, or does without it.
func (o *opener) canResume() bool {
	return o.config.AdoptSession || o.session.Resumable()
}

// discard has the broker discard the session, if the client can have one. It opens a connection for that.
//
// Parameters:
//   - ctx: bounds the call.
//
// Returns:
//   - error: the reason why there was no such connection, or nil.
func (o *opener) discard(ctx context.Context) error {
	if o.config.SessionExpiry == 0 || o.clientID == "" {
		return nil
	}

	visitor := o.visitor()

	visit, err := visitor.reach(ctx)

	o.portFits = visitor.portFits

	if err != nil {
		return err
	}

	visit.handshake.Leave()

	return nil
}

// establish opens a connection in the time that the configuration allows.
//
// Parameters:
//   - ctx: bounds the attempt too. It also ends with the client.
//
// Returns:
//   - *admission: the connection.
//   - error: the reason why there is no connection, or nil. After the end of the context it wraps the
//     cause of that end too.
func (o *opener) establish(ctx context.Context) (*admission, error) {
	timeout := o.config.ConnectTimeout

	ctx, stop := context.WithTimeoutCause(
		ctx, timeout, fmt.Errorf("no connection after %s: %w", timeout, os.ErrDeadlineExceeded),
	)
	defer stop()

	opened, err := o.negotiate(ctx)
	if err == nil {
		o.clientID = opened.info.ClientID
		o.version = opened.info.Version

		return opened, nil
	}

	if ctx.Err() != nil {
		err = fmt.Errorf("%w: %w", context.Cause(ctx), err)
	}

	o.session.Fail(err)

	return nil, err
}

// greet opens a network connection and carries out the handshake.
//
// Parameters:
//   - ctx: bounds the attempt.
//   - connect: the CONNECT packet.
//
// Returns:
//   - *admission: the connection.
//   - error: the reason why there is no connection, or nil.
func (o *opener) greet(ctx context.Context, connect *packet.Connect) (*admission, error) {
	opening, err := link.NewHandshake(connect, o.config.MaximumPacketSize, o.exchanger, newReasonError)
	if err != nil {
		return nil, err //nolint:wrapcheck // The error names the packet.
	}

	conn, err := link.Dial(ctx, o.config.Address, o.config.Dial, o.config.TLS)
	if err != nil {
		return nil, o.suspect("broker may not expect TLS", err)
	}

	answer, err := opening.Run(ctx, conn)

	// A finished TLS handshake is an answer too. A TLS alert or another protocol does not prove the setting right.
	o.portFits = o.portFits || o.config.TLS != nil || opening.IsAnswered()

	if err == nil {
		info := newConnection(connect, answer)

		return &admission{handshake: opening, terms: info.terms(connect, o.config), info: info}, nil
	}

	_, refused := errors.AsType[*ReasonError](err)
	if opening.IsRequested() && !refused {
		// The broker can have accepted the client and made a new session, which it resumes the next time.
		o.session.Doubt()
	}

	if _, bare := conn.(*net.TCPConn); bare {
		err = o.suspect("broker may expect TLS", err)
	}

	return nil, err
}

// negotiate opens a connection with a version that the broker accepts.
//
// Parameters:
//   - ctx: bounds the attempt.
//
// Returns:
//   - *admission: the connection.
//   - error: the reason why there is no connection, or nil.
func (o *opener) negotiate(ctx context.Context) (*admission, error) {
	credentials, err := o.config.Credentials(ctx)
	if err != nil {
		return nil, fmt.Errorf("credentials: %w", err)
	}

	var refusal *ReasonError

	for _, version := range o.config.versions(o.version) {
		opened, err := o.open(ctx, version, credentials)
		if err == nil {
			return opened, nil
		}

		if refusal != nil && errors.Is(err, ErrUnsupported) {
			return nil, fmt.Errorf("%w, and the configuration needs MQTT 5.0: %w", refusal, err)
		}

		next, refused := errors.AsType[*ReasonError](err)
		if !refused || next.Code != packet.UnsupportedProtocolVersion {
			return nil, err
		}

		refusal = next
	}

	return nil, refusal
}

// open opens a connection with one version.
//
// The broker can resume a session that the client knows nothing about. The client then has the broker discard it,
// and connects again.
//
// Parameters:
//   - ctx: bounds the attempt.
//   - version: the version.
//   - credentials: the user name and the password.
//
// Returns:
//   - *admission: the connection.
//   - error: the reason why there is no connection, or nil.
func (o *opener) open(ctx context.Context, version Version, credentials Credentials) (*admission, error) {
	opened, err := o.shake(ctx, version, credentials)
	if err == nil {
		return opened, nil
	}

	if !errors.Is(err, errUnknownSession) {
		return nil, err
	}

	visit, err := o.visitor().shake(ctx, version, credentials)
	if err != nil {
		return nil, fmt.Errorf("discarding an unknown session: %w", err)
	}

	visit.handshake.Leave()

	return o.shake(ctx, version, credentials)
}

// shake opens a connection with a session that the client can go on with.
//
// Parameters:
//   - ctx: bounds the attempt.
//   - version: the version.
//   - credentials: the user name and the password.
//
// Returns:
//   - *admission: the connection.
//   - error: the reason why there is no connection, or nil.
func (o *opener) shake(ctx context.Context, version Version, credentials Credentials) (*admission, error) {
	connect := o.config.connect(version, o.clientID, credentials)

	o.clientID = connect.ClientID

	if o.exchanger != nil && version == V5 {
		err := o.exchanger.Begin(ctx)
		if err != nil {
			return nil, err //nolint:wrapcheck // The error says that it comes from the authentication.
		}
		defer o.exchanger.End()

		connect.Properties.AuthenticationData, err = o.exchanger.Start(ctx)
		if err != nil {
			return nil, err //nolint:wrapcheck // The error says that it comes from the authentication.
		}
	}

	opened, err := o.greet(ctx, connect)
	if err != nil {
		return nil, err
	}

	if opened.info.SessionPresent && !o.canResume() {
		opened.handshake.Leave()

		return nil, errUnknownSession
	}

	return opened, nil
}

// suspect adds the likely mistake to the error of a connection that broke off before the broker sent a byte. It adds
// none when the TLS setting has proved right.
//
// Parameters:
//   - mistake: what can be wrong with the configuration.
//   - err: the error.
//
// Returns:
//   - error: the error, which starts with the mistake if it is likely.
func (o *opener) suspect(mistake string, err error) error {
	ended, ok := errors.AsType[*link.NetworkError](err)
	if !ok || !ended.EndedUnanswered || o.portFits {
		return err
	}

	return fmt.Errorf("%s: %w", mistake, err)
}

// visitor returns an opener for a connection that has the broker discard the session. The connection has done that
// as soon as it is open.
//
// Returns:
//   - *opener: the opener. Its connections make a clean start and have no will.
func (o *opener) visitor() *opener {
	config := *o.config

	config.SessionExpiry = 0
	config.Will = nil

	return &opener{
		config: &config, exchanger: o.exchanger, session: o.session, report: o.report, clientID: o.clientID,
		failures: 0, version: o.version, portFits: o.portFits,
	}
}
