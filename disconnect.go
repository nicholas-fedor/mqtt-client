// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"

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
	return c.supervisor.Disconnect(ctx, packet.NormalDisconnection) //nolint:wrapcheck // The error says what failed.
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
	return c.supervisor.Disconnect(ctx, packet.DisconnectWithWill) //nolint:wrapcheck // The error says what failed.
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
	return c.supervisor.EndSession(ctx) //nolint:wrapcheck // The error says what failed.
}
