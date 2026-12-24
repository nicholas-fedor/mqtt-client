// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http/httptest"
	"testing"
	"time"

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
	assert.False(t, isPassing(err))
}

// TestDialQuotesTheCertificate proves that the names in a certificate add no line to the text of the error, and that the
// error of the standard library can still be found.
func TestDialQuotesTheCertificate(t *testing.T) {
	t.Parallel()

	err := handshakeTLS(t, &tls.Config{ServerName: "example.com", RootCAs: x509.NewCertPool()}, badCertificate(t))

	require.EqualError(t, err, "TLS handshake: tls: failed to verify certificate: x509: certificate is valid for "+
		`other\nlevel=INFO\x1b[2J, not example.com`)

	_, ok := errors.AsType[x509.HostnameError](err)
	assert.True(t, ok)
	assert.False(t, isPassing(err))
}

// badCertificate returns the end of the broker of a TLS handshake. The name in its certificate has a line break and
// control characters.
func badCertificate(t *testing.T) func(broker net.Conn) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour), DNSNames: []string{"other\nlevel=INFO\x1b[2J"},
	}
	certificate, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	require.NoError(t, err)

	return func(broker net.Conn) {
		_ = tls.Server(broker, &tls.Config{
			Certificates: []tls.Certificate{{Certificate: [][]byte{certificate}, PrivateKey: key}},
		}).HandshakeContext(t.Context())
		_ = broker.Close()
	}
}

// handshakeTLS returns the error of a TLS handshake with a broker that acts on its end of the connection.
func handshakeTLS(t *testing.T, config *tls.Config, act func(broker net.Conn)) error {
	t.Helper()

	client, err := New(Config{TLS: config, Dial: func(context.Context, string, string) (net.Conn, error) {
		client, broker := net.Pipe()

		go act(broker)

		return client, nil
	}})
	require.NoError(t, err)

	_, err = client.config.dial(t.Context())
	require.Error(t, err)

	return err
}

// TestDialTLSFailures proves that only a TLS handshake that the network cuts short can succeed later, and that the error
// reports when it ended before the broker sent anything.
func TestDialTLSFailures(t *testing.T) {
	t.Parallel()

	server := httptest.NewUnstartedServer(nil)
	server.StartTLS()
	t.Cleanup(server.Close)

	serve := func(config *tls.Config) func(net.Conn) {
		return func(broker net.Conn) {
			config.Certificates = server.TLS.Certificates
			_ = tls.Server(broker, config).HandshakeContext(t.Context())
			_ = broker.Close()
		}
	}
	refuse := func(tls.ConnectionState) error { return errStub }
	cut := func(tls.ConnectionState) error { return io.ErrUnexpectedEOF }

	tests := []struct {
		config              *tls.Config
		act                 func(broker net.Conn)
		name                string
		passing, unanswered bool
	}{
		{
			name: "cut short after the certificate", passing: true,
			config: &tls.Config{InsecureSkipVerify: true, VerifyConnection: cut}, act: serve(new(tls.Config)),
		},
		{
			name: "alert as the first answer", passing: false,
			config: &tls.Config{InsecureSkipVerify: true, MaxVersion: tls.VersionTLS12},
			act:    serve(&tls.Config{MinVersion: tls.VersionTLS13}),
		},
		{
			name: "hang up", passing: true, unanswered: true, config: &tls.Config{ServerName: "example.com"},
			act: func(broker net.Conn) {
				_, _ = broker.Read(make([]byte, 1<<10))
				_ = broker.Close()
			},
		},
		{
			name: "not TLS", passing: false, config: &tls.Config{ServerName: "example.com"},
			act: func(broker net.Conn) {
				go func() { _, _ = io.Copy(io.Discard, broker) }()

				_, _ = broker.Write([]byte("HTTP/1.1 400 Bad Request"))
			},
		},
		{
			name: "refused by the application", passing: false,
			config: &tls.Config{InsecureSkipVerify: true, VerifyConnection: refuse},
			act:    serve(new(tls.Config)),
		},
		{
			name: "no certificate for the broker", passing: false,
			config: &tls.Config{InsecureSkipVerify: true, MaxVersion: tls.VersionTLS12},
			act:    serve(&tls.Config{ClientAuth: tls.RequireAnyClientCert}),
		},
		{name: "no name", passing: false, config: new(tls.Config), act: serve(new(tls.Config))},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			err := handshakeTLS(t, test.config, test.act)
			assert.Equal(t, test.passing, isPassing(err), "error: %v", err)

			ended, _ := errors.AsType[*networkError](err)
			assert.Equal(t, test.unanswered, ended != nil && ended.endedUnanswered, "error: %v", err)
		})
	}
}
