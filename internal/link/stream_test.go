// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package link

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestStreamArrival proves that the stream notes when bytes arrive, also those of a part of a packet.
func TestStreamArrival(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		network := wire.NewNetwork(t)

		go func() {
			broker := network.Accept()

			time.Sleep(time.Second)
			broker.Send(accepted[:1])
			time.Sleep(time.Second)
			broker.Send(accepted[1:])
			time.Sleep(time.Second)
			broker.Close()
		}()

		conn, err := network.Dial(t.Context(), "", "")
		require.NoError(t, err)

		stream := newStream(conn, packet.V5, 0)
		assert.Zero(t, stream.lastArrival())

		received, err := stream.next()
		require.NoError(t, err)
		assert.Equal(t, packet.TypeConnAck, received.Type())
		assert.Equal(t, 2*time.Second, stream.lastArrival())

		_, err = stream.next()
		require.ErrorIs(t, err, errHungUp)
		assert.Equal(t, 2*time.Second, stream.lastArrival())
		assert.Equal(t, 3*time.Second, stream.now())
	})
}

// TestStreamQuotesTheConnection proves that an error of the connection stays on one line when reading and when writing. A
// dial function can leave the TLS handshake to the first use of the connection.
func TestStreamQuotesTheConnection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		use  func(stream *stream) error
		name string
	}{
		{func(stream *stream) error { return stream.write(pingReq) }, "write"},
		{func(stream *stream) error { _, err := stream.next(); return err }, "read"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			act := badCertificate(t)
			client, broker := net.Pipe()

			go act(broker)

			conn := tls.Client(client, &tls.Config{ServerName: "example.com", RootCAs: x509.NewCertPool()})
			err := test.use(newStream(conn, packet.V5, 0))

			require.ErrorContains(t, err, `certificate is valid for other\nlevel=INFO\x1b[2J, not example.com`)

			_, ok := errors.AsType[x509.HostnameError](err)
			assert.True(t, ok)
		})
	}
}

// TestStreamLastWords proves that the broker hears about its own mistakes and those of the
// authentication, and about nothing else.
func TestStreamLastWords(t *testing.T) {
	t.Parallel()

	tests := []struct {
		reason  error
		name    string
		want    []byte
		version packet.Version
	}{
		{unexpectedf("packet"), "protocol error", disconnect(0x82), packet.V5},
		{fmt.Errorf("lost: %w", packet.ErrTopicAlias), "topic alias", disconnect(0x94), packet.V5},
		{new(Exchanger).failure(errStub), "authentication", disconnect(0x80), packet.V5},
		{new(Exchanger).failure(packet.ErrTooLarge), "authentication with another code", disconnect(0x80), packet.V5},
		{unexpectedf("packet"), "3.1.1", nil, packet.V311},
		{errHungUp, "lost connection", nil, packet.V5},
		{refuse(packet.TypeDisconnect, packet.NotAuthorized, "", nil), "refusal", nil, packet.V5},
		{nil, "none", nil, packet.V5},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.want, newStream(nil, test.version, 0).lastWords(test.reason))
		})
	}
}
