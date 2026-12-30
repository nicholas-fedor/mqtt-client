// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package websocket_test

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"

	"github.com/nicholas-fedor/mqtt-client/websocket"
)

// ExampleCloseError tells why the server closed the connection.
//
// The reason can repeat the token of the program, so the token is removed first.
func ExampleCloseError() {
	const token = "secret"

	// Client.Err returns such an error.
	err := fmt.Errorf("connection lost: %w", &websocket.CloseError{Code: 1008, Reason: "token secret has expired"})

	if closed, ok := errors.AsType[*websocket.CloseError](err); ok {
		fmt.Printf("%d: %q\n", closed.Code, strings.ReplaceAll(closed.Reason, token, "***"))
	}
	// Output: 1008: "token *** has expired"
}

// ExampleDialer connects through a proxy, with TLS 1.3 only.
func ExampleDialer() {
	transport := &http.Transport{
		Proxy:           http.ProxyFromEnvironment,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13},
	}
	dial := websocket.Dialer("wss://broker.example.com/mqtt", websocket.Options{
		HTTPClient: &http.Client{Transport: transport},
	})

	// The Dial field of the client's configuration takes the function.
	_ = dial
	// Output:
}

// ExampleDialer_token gets a new token for each connection.
func ExampleDialer_token() {
	newToken := func(context.Context) (string, error) { return "token", nil }

	dial := func(ctx context.Context, network, address string) (net.Conn, error) {
		token, err := newToken(ctx)
		if err != nil {
			return nil, err
		}

		return websocket.Dialer("wss://broker.example.com/mqtt", websocket.Options{
			Header: http.Header{"Authorization": {"Bearer " + token}},
		})(ctx, network, address)
	}

	// The Dial field of the client's configuration takes the function.
	_ = dial
	// Output:
}
