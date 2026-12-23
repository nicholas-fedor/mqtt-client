// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestRequestAgain proves that a request without an answer is sent again on the next connection, unless
// nobody waits for it.
func TestRequestAgain(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	first := rig.Subscribe(subscribeTo(0, "a"))
	abandoned := rig.Subscribe(subscribeTo(0, "b"))

	rig.expect(subscribeTo(1, "a"), subscribeTo(2, "b"))

	never := rig.Subscribe(subscribeTo(0, "c"))
	last := rig.Subscribe(subscribeTo(0, "d"))

	rig.AbandonRequest(abandoned)
	rig.AbandonRequest(never)
	rig.reconnect()
	rig.expect(subscribeTo(3, "a"), subscribeTo(4, "d"))

	rig.handle(
		&packet.SubAck{PacketID: 4, ReasonCodes: []packet.ReasonCode{0}},
		&packet.SubAck{PacketID: 3, ReasonCodes: []packet.ReasonCode{0}},
	)
	assert.True(t, isDone(first.Done()))
	assert.True(t, isDone(last.Done()))
}

// TestRequestAbandoned proves that the session still learns about a subscription whose caller has given up.
func TestRequestAbandoned(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	request := rig.Subscribe(subscribeTo(0, "a"))

	rig.next()
	rig.AbandonRequest(request)
	rig.handle(&packet.SubAck{PacketID: 1, ReasonCodes: []packet.ReasonCode{0}})
	rig.next()
	assert.Contains(t, rig.records, "subscription/a")
}

// TestRequestAbandonedRefused proves that a refusal that no call waits for is reported.
func TestRequestAbandonedRefused(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	request := rig.Subscribe(subscribeTo(0, "a"))

	rig.next()
	rig.AbandonRequest(request)
	rig.handle(&packet.SubAck{PacketID: 1, ReasonCodes: []packet.ReasonCode{packet.NotAuthorized}})
	require.Len(t, rig.reports, 1)
	require.ErrorIs(t, rig.reports[0], errRefused)
	assert.NotContains(t, rig.records, "subscription/a")
}

// TestRequestRefused proves that a request that the connection cannot carry fails, and that the next one
// goes out all the same.
func TestRequestRefused(t *testing.T) {
	t.Parallel()

	identified := subscribeTo(0, "a")
	identified.Properties = &packet.Properties{SubscriptionIdentifiers: []uint32{5}}

	tests := []struct {
		subscribe *packet.Subscribe
		want      error
		change    func(terms *Terms)
		name      string
	}{
		{
			subscribeTo(0, "a", "b/#"), packet.ErrUnsupported, func(terms *Terms) { terms.Wildcards = false }, "wildcards",
		},
		{
			subscribeTo(0, "$share/s/a"), packet.ErrUnsupported, func(terms *Terms) { terms.Shared = false },
			"shared subscription",
		},
		{
			identified, packet.ErrUnsupported, func(terms *Terms) { terms.Identifiers = false }, "identifier",
		},
		{
			identified, packet.ErrUnsupported,
			func(terms *Terms) { terms.Version, terms.Identifiers = packet.V311, false }, "identifier in 3.1.1",
		},
		{
			subscribeTo(0, "a long topic filter"), packet.ErrTooLarge,
			func(terms *Terms) { terms.MaximumPacketSize = 16 }, "size",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			rig := connected(t, test.change)
			refused := rig.Subscribe(test.subscribe)

			rig.Subscribe(subscribeTo(0, "$share"))

			packets := rig.next()
			require.Len(t, packets, 1)
			assert.Equal(t, []string{"$share"}, renewed(packets))
			require.True(t, isDone(refused.Done()))
			require.ErrorIs(t, refused.Answer().Err, test.want)
			assert.Equal(t, 1, rig.outbox.identifiers.count)
		})
	}
}
