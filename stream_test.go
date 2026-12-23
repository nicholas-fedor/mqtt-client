// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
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
			broker.Send(pingResp[:1])
			time.Sleep(time.Second)
			broker.Send(pingResp[1:])
			time.Sleep(time.Second)
			broker.Close()
		}()

		conn, err := network.Dial(t.Context(), "", "")
		require.NoError(t, err)

		stream := newStream(conn, V5, 0)
		assert.Zero(t, stream.lastArrival())

		received, err := stream.next()
		require.NoError(t, err)
		assert.Equal(t, packet.TypePingResp, received.Type())
		assert.Equal(t, 2*time.Second, stream.lastArrival())

		_, err = stream.next()
		require.ErrorIs(t, err, errHungUp)
		assert.Equal(t, 2*time.Second, stream.lastArrival())
		assert.Equal(t, 3*time.Second, stream.now())
	})
}

// TestStreamLastWords proves that the broker hears about its own mistakes and those of the
// authentication, and about nothing else.
func TestStreamLastWords(t *testing.T) {
	t.Parallel()

	tests := []struct {
		reason  error
		name    string
		want    []byte
		version Version
	}{
		{unexpectedf("packet"), "protocol error", disconnect(0x82), V5},
		{fmt.Errorf("lost: %w", packet.ErrTopicAlias), "topic alias", disconnect(0x94), V5},
		{new(exchanger).failure(errStub), "authentication", disconnect(0x80), V5},
		{new(exchanger).failure(packet.ErrTooLarge), "authentication with another code", disconnect(0x80), V5},
		{unexpectedf("packet"), "3.1.1", nil, V311},
		{errHungUp, "lost connection", nil, V5},
		{newReasonError(packet.TypeDisconnect, packet.NotAuthorized, "", nil), "refusal", nil, V5},
		{nil, "none", nil, V5},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.want, newStream(nil, test.version, 0).lastWords(test.reason))
		})
	}
}
