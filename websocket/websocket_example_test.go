// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package websocket_test

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"

	"github.com/nicholas-fedor/mqtt-client/websocket"
)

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
