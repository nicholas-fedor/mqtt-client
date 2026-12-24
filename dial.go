// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"

	"github.com/nicholas-fedor/mqtt-client/internal/errtext"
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
		return nil, &networkError{err: fmt.Errorf("opening the connection: %w", errtext.Wrap(err))}
	}

	if c.TLS == nil {
		return conn, nil
	}

	secured := tls.Client(conn, c.TLS)

	err = secured.HandshakeContext(ctx)
	if err != nil {
		_ = conn.Close()

		err = fmt.Errorf("TLS handshake: %w", errtext.Wrap(err))
		if isBroken(err) {
			err = &networkError{err: err}
		}

		return nil, err
	}

	return secured, nil
}

// isBroken reports whether a TLS handshake failed because of the connection below it.
//
// Parameters:
//   - failure: the error of the handshake.
//
// Returns:
//   - bool: true when it did. It is false when the client does not accept the broker.
func isBroken(failure error) bool {
	_, network := errors.AsType[net.Error](failure)

	return network || errors.Is(failure, io.EOF) || errors.Is(failure, io.ErrUnexpectedEOF) ||
		errors.Is(failure, io.ErrClosedPipe)
}

// isMismatch reports whether TLS failed because the broker and the client do not fit. A dial function can return such
// an error too.
//
// Parameters:
//   - failure: the error.
//
// Returns:
//   - bool: true when the certificate of the broker is wrong, when the broker does not speak TLS, and when it sent an
//     alert, such as for the certificate of the client.
func isMismatch(failure error) bool {
	_, untrusted := errors.AsType[*tls.CertificateVerificationError](failure)
	_, plain := errors.AsType[tls.RecordHeaderError](failure)
	operation, ok := errors.AsType[*net.OpError](failure)

	return untrusted || plain || ok && operation.Op == "remote error"
}
