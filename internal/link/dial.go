// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package link

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"

	"github.com/nicholas-fedor/mqtt-client/internal/errtext"
)

// Dial opens the network connection.
//
// Parameters:
//   - ctx: bounds the opening. The connection outlives it.
//   - address: the host and the port of the broker.
//   - open: the dial function, or nil for TCP.
//   - settings: the configuration of TLS with the name of the server, or nil for a connection without TLS.
//
// Returns:
//   - [net.Conn]: the connection, after the TLS handshake if there is one.
//   - error: an error of the dial function or of TLS, or nil.
func Dial(
	ctx context.Context, address string, open func(ctx context.Context, network, address string) (net.Conn, error),
	settings *tls.Config,
) (net.Conn, error) {
	if open == nil {
		open = new(net.Dialer).DialContext
	}

	conn, err := open(ctx, "tcp", address)
	if err != nil {
		err = fmt.Errorf("opening the connection: %w", errtext.Wrap(err))

		return nil, &NetworkError{Err: err, EndedUnanswered: false}
	}

	if settings == nil {
		return conn, nil
	}

	secured := tls.Client(conn, settings)

	err = secured.HandshakeContext(ctx)
	if err != nil {
		_ = conn.Close()

		err = errtext.Wrap(err)
		if errors.Is(err, io.EOF) {
			err = fmt.Errorf("%w: %w", errHungUp, err)
		}

		err = fmt.Errorf("TLS handshake: %w", err)
		if isBroken(err) {
			// The first message of the broker settles the version of TLS.
			unanswered := secured.ConnectionState().Version == 0

			err = &NetworkError{Err: err, EndedUnanswered: unanswered && ctx.Err() == nil}
		}

		return nil, err
	}

	return secured, nil
}

// isBroken reports whether an error says only that the connection broke.
//
// Parameters:
//   - failure: the error of the TLS handshake or of a read.
//
// Returns:
//   - bool: true when it did. It is false when the client does not accept the broker, or the broker sent an alert.
func isBroken(failure error) bool {
	_, network := errors.AsType[net.Error](failure)

	broken := network || errors.Is(failure, io.EOF) || errors.Is(failure, io.ErrUnexpectedEOF) ||
		errors.Is(failure, io.ErrClosedPipe) || errors.Is(failure, errHungUp)

	return broken && !isMismatch(failure)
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
