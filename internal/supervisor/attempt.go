// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"

	"github.com/nicholas-fedor/mqtt-client/internal/link"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// errUnknownSession reports a session at the broker that the client knows nothing about.
var errUnknownSession = errors.New("broker resumed a session that the client does not know")

// canResume reports whether the client can go on with a session of the broker.
//
// Returns:
//   - bool: true when the client has state for the session, or does without it.
func (o *opener) canResume() bool {
	return o.config.AdoptSession || o.config.Session.Resumable()
}

// greet opens a network connection and carries out the handshake.
//
// Parameters:
//   - ctx: bounds the attempt.
//   - connect: the CONNECT packet.
//
// Returns:
//   - *Admission: the connection.
//   - error: the reason why there is no connection, or nil.
func (o *opener) greet(ctx context.Context, connect *packet.Connect) (*Admission, error) {
	opening, err := link.NewHandshake(connect, o.config.MaximumPacketSize, o.exchanger, o.config.Refusal)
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
		properties := cmp.Or(answer.Properties, new(packet.Properties))

		return &Admission{
			Handshake: opening, Connect: connect, Answer: answer,
			ClientID: cmp.Or(properties.AssignedClientIdentifier, connect.ClientID),
		}, nil
	}

	_, _, refused := o.config.Inspect(err)
	if opening.IsRequested() && !refused {
		// The broker can have accepted the client and made a new session, which it resumes the next time.
		o.config.Session.Doubt()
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
//   - *Admission: the connection.
//   - error: the reason why there is no connection, or nil.
func (o *opener) negotiate(ctx context.Context) (*Admission, error) {
	prepared, err := o.config.Prepare(ctx)
	if err != nil {
		return nil, err
	}

	var refusal error

	for _, version := range o.versions() {
		opened, err := o.open(ctx, version, prepared)
		if err == nil {
			return opened, nil
		}

		if refusal != nil && errors.Is(err, packet.ErrUnsupported) {
			return nil, fmt.Errorf("%w, and the configuration needs MQTT 5.0: %w", refusal, err)
		}

		_, code, refused := o.config.Inspect(err)
		if !refused || code != packet.UnsupportedProtocolVersion {
			return nil, err
		}

		refusal = err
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
//   - prepared: makes the CONNECT packet.
//
// Returns:
//   - *Admission: the connection.
//   - error: the reason why there is no connection, or nil.
func (o *opener) open(
	ctx context.Context, version packet.Version, prepared func(request Request) *packet.Connect,
) (*Admission, error) {
	opened, err := o.shake(ctx, version, prepared)
	if err == nil {
		return opened, nil
	}

	if !errors.Is(err, errUnknownSession) {
		return nil, err
	}

	o.visiting = true

	visit, err := o.shake(ctx, version, prepared)

	o.visiting = false

	if err != nil {
		return nil, fmt.Errorf("discarding an unknown session: %w", err)
	}

	visit.Handshake.Leave()

	return o.shake(ctx, version, prepared)
}

// shake opens a connection with a session that the client can go on with.
//
// Parameters:
//   - ctx: bounds the attempt.
//   - version: the version.
//   - prepared: makes the CONNECT packet.
//
// Returns:
//   - *Admission: the connection.
//   - error: the reason why there is no connection, or nil.
func (o *opener) shake(
	ctx context.Context, version packet.Version, prepared func(request Request) *packet.Connect,
) (*Admission, error) {
	connect := prepared(Request{ClientID: o.clientID, Version: version, Discard: o.visiting})

	o.clientID = connect.ClientID

	if o.exchanger != nil && version == packet.V5 {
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

	if opened.Answer.SessionPresent && !o.canResume() {
		opened.Handshake.Leave()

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

// versions returns the versions to try in order. The one that worked last comes first.
//
// Returns:
//   - []packet.Version: the versions. There is at least one.
func (o *opener) versions() []packet.Version {
	if o.version == 0 {
		return o.config.Versions
	}

	others := slices.DeleteFunc(slices.Clone(o.config.Versions), func(version packet.Version) bool {
		return version == o.version
	})

	return slices.Insert(others, 0, o.version)
}
