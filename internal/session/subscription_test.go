// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestSubscribe proves that the caller gets the reason code of each topic filter, and that the session
// holds the subscriptions that the broker accepted.
func TestSubscribe(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	request := rig.Subscribe(subscribeTo(0, "a", "b", "c"))

	rig.expect(subscribeTo(1, "a", "b", "c"))
	assert.False(t, isDone(request.Done()))

	codes := []packet.ReasonCode{packet.GrantedQoS1, packet.NotAuthorized, packet.GrantedQoS0}
	properties := &packet.Properties{ReasonString: "partly"}
	rig.handle(&packet.SubAck{PacketID: 1, ReasonCodes: codes, Properties: properties})
	require.True(t, isDone(request.Done()))
	assert.Equal(t, codes, request.Answer().Codes)
	assert.Equal(t, properties, request.Answer().Properties)
	require.EqualError(t, request.Answer().Err, "refused: SUBACK Not authorized (0x87) b")

	rig.next()
	assert.Equal(t, []string{"client", "subscription/a", "subscription/c"}, keys(rig.records))
	assert.Zero(t, rig.outbox.identifiers.count)
}

// TestUnsubscribe proves that a subscription is forgotten once the broker confirms its end.
func TestUnsubscribe(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// The packet has the codes, and the caller gets those that it wants.
		codes, want []packet.ReasonCode
		left        []string
		version     packet.Version
	}{
		{
			name: "5.0", version: packet.V5, left: []string{"client", "subscription/b"},
			codes: []packet.ReasonCode{packet.NoSubscriptionExisted, packet.NotAuthorized},
			want:  []packet.ReasonCode{packet.NoSubscriptionExisted, packet.NotAuthorized},
		},
		{
			name: "3.1.1", version: packet.V311, left: []string{"client"},
			want: []packet.ReasonCode{packet.Success, packet.Success},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			rig := connected(t, func(terms *Terms) { terms.Version = test.version })
			rig.Subscribe(subscribeTo(0, "a", "b"))
			rig.next()
			rig.handle(&packet.SubAck{PacketID: 1, ReasonCodes: []packet.ReasonCode{0, 0}})

			request := rig.Unsubscribe(&packet.Unsubscribe{Filters: []string{"a", "b"}})
			rig.expect(&packet.Unsubscribe{Filters: []string{"a", "b"}, PacketID: 2})
			rig.handle(&packet.UnsubAck{PacketID: 2, ReasonCodes: test.codes})
			require.True(t, isDone(request.Done()))
			assert.Equal(t, test.want, request.Answer().Codes)

			rig.next()
			assert.Equal(t, test.left, keys(rig.records))
		})
	}
}

// TestRenew proves that the session subscribes again when the broker has lost it, before it sends anything
// else. A client that restarts before the broker answers does it too.
func TestRenew(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	identified := subscribeTo(0, "b")
	identified.Properties = &packet.Properties{SubscriptionIdentifiers: []uint32{5}}

	rig.Subscribe(identified)
	rig.Subscribe(subscribeTo(0, "c", "a", "a"))
	rig.next()
	rig.handle(
		&packet.SubAck{PacketID: 1, ReasonCodes: []packet.ReasonCode{1}},
		&packet.SubAck{PacketID: 2, ReasonCodes: []packet.ReasonCode{1, 1, 1}},
	)
	rig.next()

	rig.publish("x", packet.AtMostOnce)
	rig.Unsubscribe(&packet.Unsubscribe{Filters: []string{"c"}})

	rig.terms.Present = false
	rig.reconnect()

	identified.PacketID = 4
	rig.expect(
		subscribeTo(3, "a"), identified, subscribeTo(5, "c"), &packet.Unsubscribe{Filters: []string{"c"}, PacketID: 6},
		message("x", packet.AtMostOnce, 0),
	)

	for name, present := range map[string]bool{"resumed": true, "lost again": false} {
		next := rig.restart()

		next.terms.Present = present
		next.begin()

		identified.PacketID = 2

		assert.Equal(t, []packet.Packet{subscribeTo(1, "a"), identified, subscribeTo(3, "c")}, next.next(), name)
	}

	// The answers of the broker complete the renewal.
	rig.handle(
		&packet.SubAck{PacketID: 3, ReasonCodes: []packet.ReasonCode{1}},
		&packet.SubAck{PacketID: 4, ReasonCodes: []packet.ReasonCode{1}},
		&packet.SubAck{PacketID: 5, ReasonCodes: []packet.ReasonCode{packet.NotAuthorized}},
	)
	rig.next()
	require.Len(t, rig.reports, 1)
	require.EqualError(t, rig.reports[0], "refused: SUBACK Not authorized (0x87) c")

	rig = rig.restart()
	rig.terms.Present = true
	rig.begin()
	rig.expect()
	assert.Equal(t, []string{"client", "subscription/a", "subscription/b"}, keys(rig.records))
}

// renewed returns the topic filters of SUBSCRIBE packets.
func renewed(packets []packet.Packet) []string {
	var filters []string

	for _, next := range packets {
		if subscribe, ok := next.(*packet.Subscribe); ok {
			filters = append(filters, subscribe.Subscriptions[0].Filter)
		}
	}

	return filters
}

// TestRenewUnsupported proves that the application learns about a subscription that the broker does not
// support anymore.
func TestRenewUnsupported(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	rig.Subscribe(subscribeTo(0, "a/+"))
	rig.next()
	rig.handle(&packet.SubAck{PacketID: 1, ReasonCodes: []packet.ReasonCode{1}})

	rig.terms.Present = false
	rig.terms.Wildcards = false
	rig.reconnect()
	assert.Empty(t, rig.next())
	require.Len(t, rig.reports, 1)
	require.ErrorIs(t, rig.reports[0], packet.ErrUnsupported)
	require.ErrorContains(t, rig.reports[0], `subscription to "a/+"`)
	assert.Equal(t, []string{"client"}, keys(rig.records))
}

// TestRenewOvertaken proves that a subscription is not renewed with options that the application has
// replaced in the meantime.
func TestRenewOvertaken(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	rig.Subscribe(subscribeTo(0, "a"))
	rig.next()
	rig.handle(&packet.SubAck{PacketID: 1, ReasonCodes: []packet.ReasonCode{1}})

	rig.terms.Present = false
	rig.reconnect()

	replaced := subscribeTo(0, "a")
	replaced.Subscriptions[0].QoS = packet.ExactlyOnce
	rig.Subscribe(replaced)
	assert.Len(t, rig.next(), 2)
	rig.handle(&packet.SubAck{PacketID: 3, ReasonCodes: []packet.ReasonCode{2}})

	rig.terms.Present = true
	rig.reconnect()
	rig.expect()

	rig.terms.Present = false
	rig.reconnect()

	replaced.PacketID = 4
	rig.expect(replaced)
}

// TestRenewInDoubt proves that the session renews the subscriptions when the broker can have replaced it unnoticed.
// The retained messages come again only if the subscription is new, unless they can have been lost with the connection
// of an earlier renewal. A client that restarts renews the subscriptions too.
func TestRenewInDoubt(t *testing.T) {
	t.Parallel()

	never := subscribeTo(0, "b")
	never.Subscriptions[0].RetainHandling = packet.DoNotSendRetained

	rig := connected(t, func(*Terms) {})
	rig.Subscribe(subscribeTo(0, "a"))
	rig.Subscribe(never)
	rig.next()
	rig.handle(
		&packet.SubAck{PacketID: 1, ReasonCodes: []packet.ReasonCode{1}},
		&packet.SubAck{PacketID: 2, ReasonCodes: []packet.ReasonCode{1}},
	)
	rig.End(errStub)
	rig.Doubt()
	rig.Doubt()
	rig.next()

	next := rig.restart()
	next.begin()
	assert.Equal(t, []string{"a", "b"}, renewed(next.next()))

	ifNew := subscribeTo(3, "a")
	ifNew.Subscriptions[0].RetainHandling = packet.SendRetainedIfNew
	never.PacketID = 4

	rig.begin()
	rig.expect(ifNew, never)

	never.PacketID = 6

	rig.reconnect()
	rig.expect(subscribeTo(5, "a"), never)
	rig.handle(
		&packet.SubAck{PacketID: 5, ReasonCodes: []packet.ReasonCode{1}},
		&packet.SubAck{PacketID: 6, ReasonCodes: []packet.ReasonCode{1}},
	)
	rig.next()

	rig.reconnect()
	rig.expect()
}

// TestRenewInDoubtFully proves that the session asks for the retained messages when it knows that the broker has a new
// session, and in 3.1.1.
func TestRenewInDoubtFully(t *testing.T) {
	t.Parallel()

	for name, change := range map[string]func(*Terms){
		"new session": func(terms *Terms) { terms.Present = false },
		"3.1.1":       func(terms *Terms) { terms.Version = packet.V311 },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rig := connected(t, func(*Terms) {})
			rig.Subscribe(subscribeTo(0, "a"))
			rig.next()
			rig.handle(&packet.SubAck{PacketID: 1, ReasonCodes: []packet.ReasonCode{1}})
			rig.End(errStub)
			rig.Doubt()

			change(&rig.terms)
			rig.begin()
			rig.expect(subscribeTo(2, "a"))
		})
	}
}

// TestRenewStored proves that a subscription is stored as soon as the session lasts, also when an earlier
// renewal of it got no answer.
func TestRenewStored(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(terms *Terms) {
		terms.Lasting = false
		terms.Present = false
	})
	rig.Subscribe(subscribeTo(0, "a"))
	rig.next()
	rig.handle(&packet.SubAck{PacketID: 1, ReasonCodes: []packet.ReasonCode{1}})

	rig.reconnect()
	rig.next()

	rig.terms.Lasting = true
	rig.reconnect()
	rig.next()
	assert.Equal(t, []string{"client", "subscription/a"}, keys(rig.records))
}
