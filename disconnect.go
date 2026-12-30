// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"fmt"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Disconnect ends the connection and stops the client for good. The broker does not publish the will.
//
// Parameters:
//   - ctx: when it ends, the connection is closed without another word.
//
// Returns:
//   - error: the reason why the broker did not get the DISCONNECT packet, or nil. It is also nil when
//     there is no connection.
func (c *Client) Disconnect(ctx context.Context) error {
	_, err := c.end(ctx, c.stop(ErrClosed), packet.NormalDisconnection, nil)

	return err
}

// DisconnectWithWill is [Client.Disconnect], except that the broker publishes the will of the open
// connection.
//
// Parameters:
//   - ctx: when it ends, the connection is closed without another word.
//
// Returns:
//   - error: the reason why the broker did not get the DISCONNECT packet, or nil. 3.1.1 has no packet for
//     this, so the client closes the connection, which has the same effect.
func (c *Client) DisconnectWithWill(ctx context.Context) error {
	_, err := c.end(ctx, c.stop(ErrClosed), packet.DisconnectWithWill, nil)

	return err
}

// EndSession is [Client.Disconnect], except that the broker and the client also forget the session.
//
// Without a connection it takes a new one to end the session, and so it does on 3.1.1. That works on a stopped
// client too, so the call can be repeated after an error.
//
// Parameters:
//   - ctx: bounds the call.
//
// Returns:
//   - error: the reason why the session is still there, or nil.
func (c *Client) EndSession(ctx context.Context) error {
	c.mu.Lock()

	c.ending++
	c.mu.Unlock()

	// The client has not stopped until then. The application can close the store after that.
	defer func() {
		c.mu.Lock()
		defer c.mu.Unlock()

		c.ending--

		c.conclude()
	}()

	var ended bool

	transport := c.stop(ErrClosed)
	if transport != nil {
		var properties *packet.Properties

		// In 5.0 the end of the connection can end the session.
		if transport.info.Version == V5 {
			properties = new(packet.Properties)
			properties.SessionExpiryInterval = new(uint32(0))
		}

		told, err := c.end(ctx, transport, packet.NormalDisconnection, properties)
		if err != nil && ctx.Err() != nil {
			return fmt.Errorf("ending the session: %w", err)
		}

		// Another call can have ended the connection before, with a packet that leaves the session.
		ended = told && properties != nil
	}

	err := c.await(ctx, c.occupy)
	if err != nil {
		return fmt.Errorf("ending the session: %w", err)
	}
	defer c.rest()

	if !ended {
		err = c.opener.discard(ctx)
		if err != nil {
			return fmt.Errorf("ending the session: %w", err)
		}
	}

	return c.session.Clear() //nolint:wrapcheck // The error says what failed.
}

// end ends the connection and waits until nobody is busy with the client, which is closed. It does not wait for a
// call of EndSession that is busy after the connection.
//
// Parameters:
//   - ctx: when it ends, the connection is closed at once.
//   - transport: the connection, or nil.
//   - code: the reason code for the broker.
//   - properties: the properties of the DISCONNECT packet, or nil.
//
// Returns:
//   - bool: true when the connection ended with this reason code and these properties.
//   - error: the reason why the broker did not get the DISCONNECT packet, the cause of the end of the context,
//     or nil.
func (c *Client) end(
	ctx context.Context, transport *transport, code ReasonCode, properties *packet.Properties,
) (bool, error) {
	first := transport != nil && transport.leave(code, properties)
	isOver := func() bool { return c.isOver(transport) }

	err := c.await(ctx, isOver)
	if err != nil {
		err = fmt.Errorf("waiting for the end of the connection: %w", err)
	}

	if transport == nil {
		return false, err
	}

	if err != nil {
		_ = transport.stream.conn.Close()
		_ = c.await(context.WithoutCancel(ctx), isOver) //nolint:errcheck // Its context does not end.
	}

	failure := transport.outcome()
	if err != nil && failure != nil {
		return false, fmt.Errorf("%w: %w", err, failure)
	}

	return first && failure == nil, failure
}

// isOver reports whether a connection has ended and nobody is busy with it. The caller holds mu.
//
// Parameters:
//   - transport: the connection, or nil.
//
// Returns:
//   - bool: true when it has. A call of EndSession can then be busy with another connection.
func (c *Client) isOver(transport *transport) bool {
	return !c.busy || transport != nil && c.transport != transport && c.ending > 0
}

// stop closes the client, which ends every call that waits. Only the first call has an effect.
//
// Parameters:
//   - reason: an [ErrClosed], which wraps the reason if there is one.
//
// Returns:
//   - *transport: the connection to end, or nil.
func (c *Client) stop(reason error) *transport {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.life.Err() == nil {
		c.finish(reason)
		c.session.Close(reason)
		c.conclude()
	}

	return c.transport
}
