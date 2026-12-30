// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"fmt"
)

// Authenticator carries out an enhanced authentication, such as SCRAM or Kerberos.
//
// One exchange calls Start, then Continue for each challenge, then Finish. The client runs one exchange
// for each connection and for each [Client.Reauthenticate], and never two at a time. An error from a
// method ends the connection.
type Authenticator interface {
	// Method returns the name of the authentication method. It is always the same.
	Method() string
	// Start begins an exchange and returns the first data for the broker, or nil for none.
	Start(ctx context.Context) ([]byte, error)
	// Continue answers a challenge of the broker.
	Continue(ctx context.Context, challenge []byte) ([]byte, error)
	// Finish gets the data that comes with the success, or nil. It can check the identity of the broker.
	Finish(ctx context.Context, data []byte) error
}

// Reauthenticate authenticates the client again on the open connection, for example before a ticket
// expires.
//
// Parameters:
//   - ctx: bounds the exchange.
//
// Returns:
//   - error: the reason why the authentication failed, or nil. The connection then ends too. Without a
//     connection it is an [ErrConnectionLost], since the next one authenticates anyway.
func (c *Client) Reauthenticate(ctx context.Context) error {
	if c.config.Authenticator == nil {
		return fmt.Errorf("%w: no Authenticator", ErrConfig)
	}

	line, err := c.current()
	if err != nil {
		return err
	}

	return line.transport.Reauthenticate(ctx) //nolint:wrapcheck // It is the reason for the end.
}
