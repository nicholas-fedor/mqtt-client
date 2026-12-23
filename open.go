// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// establish opens a connection in the time that the configuration allows.
//
// Parameters:
//   - ctx: bounds the attempt too.
//
// Returns:
//   - *transport: the connection. The caller has to run it.
//   - error: the reason why there is no connection, or nil. After the end of the context it wraps the
//     cause of that end too.
func (c *Client) establish(ctx context.Context) (*transport, error) {
	ctx, release := within(ctx, c.life)
	defer release()

	timeout := c.config.ConnectTimeout

	ctx, stop := context.WithTimeoutCause(
		ctx, timeout, fmt.Errorf("no connection after %s: %w", timeout, os.ErrDeadlineExceeded),
	)
	defer stop()

	transport, err := c.negotiate(ctx)
	if err == nil {
		return transport, nil
	}

	if ctx.Err() != nil {
		err = fmt.Errorf("%w: %w", context.Cause(ctx), err)
	}

	return nil, err
}

// negotiate opens a connection with a version that the broker accepts.
//
// Parameters:
//   - ctx: bounds the attempt.
//
// Returns:
//   - *transport: the connection.
//   - error: the reason why there is no connection, or nil.
func (c *Client) negotiate(ctx context.Context) (*transport, error) {
	credentials, err := c.config.Credentials(ctx)
	if err != nil {
		return nil, fmt.Errorf("credentials: %w", err)
	}

	var refusal *ReasonError

	for _, version := range c.config.versions(c.version) {
		transport, err := c.open(ctx, version, credentials)
		if err == nil {
			return transport, nil
		}

		if refusal != nil && errors.Is(err, ErrUnsupported) {
			// The options leave only the version that the broker refused.
			return nil, fmt.Errorf("%w, and the configuration is %w", refusal, err)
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
// Parameters:
//   - ctx: bounds the attempt.
//   - version: the version.
//   - credentials: the user name and the password.
//
// Returns:
//   - *transport: the connection.
//   - error: the reason why there is no connection, or nil.
func (c *Client) open(ctx context.Context, version Version, credentials Credentials) (*transport, error) {
	connect := c.config.connect(version, c.clientID, credentials)

	if c.exchanger != nil && version == V5 {
		err := c.exchanger.begin(ctx)
		if err != nil {
			return nil, err
		}
		defer c.exchanger.end()

		connect.Properties.AuthenticationData, err = c.exchanger.start(ctx)
		if err != nil {
			return nil, err
		}
	}

	request, err := packet.Append(nil, version, connect)
	if err != nil {
		return nil, err //nolint:wrapcheck // The error names the packet.
	}

	conn, err := c.config.dial(ctx)
	if err != nil {
		return nil, err
	}

	stream := newStream(conn, version, c.config.MaximumPacketSize)
	opening := &handshake{
		stream: stream, exchanger: c.exchanger, connect: connect, writing: newTurn(), requested: false, ended: false,
	}

	answer, err := opening.run(ctx, request)
	if err != nil {
		return nil, err
	}

	info := newConnection(connect, answer)

	return c.newTransport(stream, info, info.terms(connect, c.config.OutboundTopicAliases)), nil
}
