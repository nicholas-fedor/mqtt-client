// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// serveTLS returns a dial function whose connections lead to a TLS server, and the authority of its
// certificate. The server sends back what it reads.
func serveTLS(t *testing.T) (func(context.Context, string, string) (net.Conn, error), *x509.CertPool) {
	t.Helper()

	server := httptest.NewUnstartedServer(nil)
	server.StartTLS()
	t.Cleanup(server.Close)

	authorities := x509.NewCertPool()
	authorities.AddCert(server.Certificate())

	return func(_ context.Context, network, address string) (net.Conn, error) {
		assert.Equal(t, "tcp", network)
		assert.Equal(t, "example.com:8883", address)

		client, broker := net.Pipe()

		go func() {
			secured := tls.Server(broker, &tls.Config{Certificates: server.TLS.Certificates})
			_, _ = io.Copy(secured, secured)
			_ = secured.Close()
		}()

		return client, nil
	}, authorities
}

// TestDialWithTLS proves that the client runs TLS over the connection of the dial function, and that it
// checks the certificate against the host of the address.
func TestDialWithTLS(t *testing.T) {
	t.Parallel()

	dial, authorities := serveTLS(t)
	client, err := New(Config{Address: "example.com", Dial: dial, TLS: &tls.Config{RootCAs: authorities}})
	require.NoError(t, err)

	conn, err := client.config.dial(t.Context())
	require.NoError(t, err)

	_, err = conn.Write([]byte("hello"))
	require.NoError(t, err)

	echo := make([]byte, 5)
	_, err = io.ReadFull(conn, echo)
	require.NoError(t, err)
	assert.Equal(t, "hello", string(echo))
	require.NoError(t, conn.Close())
}

// TestDialRefusesTheCertificate proves that a certificate of an unknown authority ends the attempt.
func TestDialRefusesTheCertificate(t *testing.T) {
	t.Parallel()

	dial, _ := serveTLS(t)
	client, err := New(Config{Address: "example.com", Dial: dial, TLS: &tls.Config{RootCAs: x509.NewCertPool()}})
	require.NoError(t, err)

	_, err = client.config.dial(t.Context())

	_, ok := errors.AsType[*tls.CertificateVerificationError](err)
	assert.True(t, ok, "error: %v", err)
}
