// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
)

// dial opens the network connection.
//
// Parameters:
//   - ctx: bounds the opening. The connection outlives it.
//
// Returns:
//   - [net.Conn]: the connection, after the TLS handshake if there is one.
//   - error: an error of the dial function or of TLS, or nil.
func (c *Config) dial(ctx context.Context) (net.Conn, error) {
	open := c.Dial
	if open == nil {
		open = new(net.Dialer).DialContext
	}

	conn, err := open(ctx, "tcp", c.Address)
	if err != nil {
		return nil, fmt.Errorf("opening the connection: %w", err)
	}

	if c.TLS == nil {
		return conn, nil
	}

	secured := tls.Client(conn, c.TLS)

	err = secured.HandshakeContext(ctx)
	if err != nil {
		_ = conn.Close()

		return nil, fmt.Errorf("TLS handshake: %w", err)
	}

	return secured, nil
}
