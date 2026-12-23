// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet_test

import (
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestConversation runs both sides of a short connection of each version over a pipe.
func TestConversation(t *testing.T) {
	t.Parallel()

	for _, version := range []packet.Version{packet.V311, packet.V5} {
		t.Run(version.String(), func(t *testing.T) {
			t.Parallel()

			clientSide, serverSide := net.Pipe()
			client := packet.NewReader(clientSide, version, 0)
			server := packet.NewReader(serverSide, 0, 0)

			subscription := packet.Subscription{Filter: "home/#", QoS: packet.AtLeastOnce}
			message := &packet.Publish{Topic: "home/door", Payload: []byte("open"), QoS: packet.AtLeastOnce, PacketID: 7}

			conversation := []struct {
				packet     packet.Packet
				fromServer bool
			}{
				{&packet.Connect{Version: version, ClientID: "id", CleanStart: true}, false},
				{&packet.ConnAck{}, true},
				{&packet.Subscribe{PacketID: 1, Subscriptions: []packet.Subscription{subscription}}, false},
				{&packet.SubAck{PacketID: 1, ReasonCodes: []packet.ReasonCode{packet.GrantedQoS1}}, true},
				{message, true},
				{&packet.PubAck{PacketID: 7}, false},
				{&packet.PingReq{}, false},
				{&packet.PingResp{}, true},
				{&packet.Disconnect{}, false},
			}

			for _, step := range conversation {
				from, to := clientSide, server
				if step.fromServer {
					from, to = serverSide, client
				}

				encoded, err := packet.Append(nil, version, step.packet)
				require.NoError(t, err)

				go func() { _, _ = from.Write(encoded) }()

				got, err := to.Read()
				require.NoError(t, err)
				assert.Equal(t, step.packet, got)
			}
		})
	}
}
