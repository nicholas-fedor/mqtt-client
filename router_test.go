// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestRouter proves which functions get a message, and in which order.
func TestRouter(t *testing.T) {
	t.Parallel()

	var got []string

	router := new(Router)
	note := func(name string) HandlerFunc {
		return func(_ context.Context, delivery *Delivery) { got = append(got, name+" "+delivery.Topic) }
	}
	receive := func(topic string) []string {
		got = nil

		router.Receive(t.Context(), &Delivery{Topic: topic})

		return got
	}

	assert.Empty(t, receive("a/b"))

	require.NoError(t, router.Handle("a/+", note("first")))
	require.NoError(t, router.Handle("$share/s/a/#", note("shared")))
	require.NoError(t, router.Handle("a/c", note("exact")))

	assert.Equal(t, []string{"first a/b", "shared a/b"}, receive("a/b"))
	assert.Equal(t, []string{"first a/c", "shared a/c", "exact a/c"}, receive("a/c"))
	assert.Empty(t, receive("b"))

	require.NoError(t, router.Handle("a/+", note("second")))
	assert.Equal(t, []string{"shared a/b", "second a/b"}, receive("a/b"))

	router.Remove("$share/s/a/#")
	router.Remove("unknown")
	assert.Equal(t, []string{"second a/b"}, receive("a/b"))

	require.ErrorIs(t, router.Handle("a/#/b", note("invalid")), packet.ErrMalformed)
	assert.Equal(t, []string{"second a/b"}, receive("a/b"))
}

// TestRouterChangesItself proves that a function can change the router that calls it.
func TestRouterChangesItself(t *testing.T) {
	t.Parallel()

	calls := 0
	router := new(Router)

	require.NoError(t, router.Handle("a", func(context.Context, *Delivery) {
		calls++

		router.Remove("a")
		assert.NoError(t, router.Handle("b", ignore))
	}))

	for range 2 {
		router.Receive(t.Context(), &Delivery{Topic: "a"})
	}

	assert.Equal(t, 1, calls)
}

// TestRouterMessageChanges proves that a function that changes the message does not decide which other functions
// get it.
func TestRouterMessageChanges(t *testing.T) {
	t.Parallel()

	calls := 0
	router := new(Router)

	require.NoError(t, router.Handle("a/+", func(_ context.Context, delivery *Delivery) { delivery.Topic = "b" }))
	require.NoError(t, router.Handle("a/#", func(context.Context, *Delivery) { calls++ }))
	require.NoError(t, router.Handle("b", func(context.Context, *Delivery) { assert.Fail(t, "the topic was a/b") }))

	router.Receive(t.Context(), &Delivery{Topic: "a/b"})
	assert.Equal(t, 1, calls)
}

// TestRouterWithoutAMatch proves that a message that no function gets is acknowledged, counted and reported,
// also when the application acknowledges the others.
func TestRouterWithoutAMatch(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var reports []string

		router := new(Router)
		require.NoError(t, router.Handle("a", ignore))

		client, broker := opened(t, Config{
			Handler: router, ManualAck: true, OnError: func(err error) { reports = append(reports, err.Error()) },
		}, accepted)

		broker.Send(published(0x32, "b", 1, ""), published(0x32, "a", 2, ""), published(0x30, "b", 0, ""))
		broker.Expect(wire.Packet(0x40, wire.U16(1)))
		assertUsable(t, client, broker)
		synctest.Wait()
		assert.Equal(t, uint64(2), client.Dropped())
		assert.NotEmpty(t, reports)
		assert.Equal(t, `message dropped: message for "b": no topic filter of the router matches`, reports[0])
	})
}

// TestRouterInARouter proves that a message counts as dropped only when no router has a function for it, however
// deep they are nested.
func TestRouterInARouter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// inner holds the topic filter of each inner router.
		inner []string
		want  uint64
	}{
		{"the first one has a function", []string{"a/x", "b"}, 0},
		{"the last one has a function", []string{"b", "a/x"}, 0},
		{"none has a function", []string{"b", "c"}, 1},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				outer := new(Router)

				for index, filter := range test.inner {
					inner := new(Router)
					require.NoError(t, inner.Handle(filter, ignore))
					require.NoError(t, outer.Handle([]string{"a/+", "a/#"}[index], inner.Receive))
				}

				client, broker := opened(t, Config{Handler: outer, ManualAck: true}, accepted)

				broker.Send(published(0x32, "a/x", 1, ""))

				if test.want > 0 {
					broker.Expect(wire.Packet(0x40, wire.U16(1)))
				}

				assertUsable(t, client, broker)
				assert.Equal(t, test.want, client.Dropped())
			})
		})
	}
}
