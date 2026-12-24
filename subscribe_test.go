// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// subscribing makes a request in a goroutine. The results are valid after the error has arrived.
func subscribing(request func() ([]Result, error)) (*[]Result, <-chan error) {
	results := new([]Result)

	return results, start(func() error {
		var err error

		*results, err = request()

		return err
	})
}

// TestClientSubscribe proves the exchange for subscriptions in both versions, and what the call returns.
func TestClientSubscribe(t *testing.T) {
	t.Parallel()

	user := []UserProperty{{Key: "k", Value: "v"}}
	reason := wire.Properties(wire.Property(0x1F, wire.Data("why")), wire.Pair("k", "v"))

	tests := []struct {
		name          string
		sent, answers [][]byte
		want          []Result
		subscriptions []Subscription
		version       Version
	}{
		{
			"5.0",
			[][]byte{wire.Packet(0x82, wire.U16(1), wire.Properties(), wire.Data("a/+"), []byte{1}, wire.Data("b"), []byte{2})},
			[][]byte{wire.Packet(0x90, wire.U16(1), reason, []byte{1, 0})},
			[]Result{{Code: packet.GrantedQoS1, Reason: "why", UserProperties: user}, {Reason: "why", UserProperties: user}},
			[]Subscription{{Filter: "a/+", QoS: AtLeastOnce}, {Filter: "b", QoS: ExactlyOnce}},
			V5,
		},
		{
			"3.1.1",
			[][]byte{wire.Packet(0x82, wire.U16(1), wire.Data("a/+"), []byte{1}, wire.Data("b"), []byte{2})},
			[][]byte{wire.Packet(0x90, wire.U16(1), []byte{1, 2})},
			[]Result{{Code: packet.GrantedQoS1}, {Code: packet.GrantedQoS2}},
			[]Subscription{{Filter: "a/+", QoS: AtLeastOnce}, {Filter: "b", QoS: ExactlyOnce}},
			V311,
		},
		{
			"every option",
			[][]byte{wire.Packet(
				0x82, wire.U16(1), wire.Properties(wire.Property(0x0B, []byte{9}), wire.Pair("k", "v")), wire.Data("a"),
				[]byte{0x2D},
			)},
			[][]byte{wire.Packet(0x90, wire.U16(1), wire.Properties(), []byte{0})},
			[]Result{{}},
			[]Subscription{{
				Filter: "a", QoS: AtLeastOnce, NoLocal: true, RetainAsPublished: true,
				RetainHandling: packet.DoNotSendRetained, Identifier: 9, UserProperties: user,
			}},
			V5,
		},
		{
			"packets for each identifier and user property",
			[][]byte{
				wire.Packet(0x82, wire.U16(1), wire.Properties(), wire.Data("a"), []byte{0}),
				wire.Packet(
					0x82, wire.U16(2), wire.Properties(wire.Property(0x0B, []byte{9})), wire.Data("b"), []byte{0}, wire.Data("c"),
					[]byte{0},
				),
				wire.Packet(
					0x82, wire.U16(3), wire.Properties(wire.Property(0x0B, []byte{9}), wire.Pair("k", "v")), wire.Data("d"),
					[]byte{0},
				),
			},
			[][]byte{
				wire.Packet(0x90, wire.U16(3), wire.Properties(), []byte{2}),
				wire.Packet(0x90, wire.U16(1), wire.Properties(), []byte{0}),
				wire.Packet(0x90, wire.U16(2), wire.Properties(), []byte{0, 1}),
			},
			[]Result{{}, {}, {Code: packet.GrantedQoS1}, {Code: packet.GrantedQoS2}},
			[]Subscription{
				{Filter: "a"},
				{Filter: "b", Identifier: 9},
				{Filter: "c", Identifier: 9},
				{Filter: "d", Identifier: 9, UserProperties: user},
			},
			V5,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, broker := opened(t, Config{Version: test.version, Handler: HandlerFunc(ignore)}, acceptedIn(test.version))
				results, failure := subscribing(func() ([]Result, error) {
					return client.Subscribe(t.Context(), test.subscriptions...)
				})

				broker.Expect(test.sent...)
				synctest.Wait()
				assert.Empty(t, failure)
				broker.Send(test.answers...)
				require.NoError(t, <-failure)
				assert.Equal(t, test.want, *results)
			})
		})
	}
}

// TestClientSubscribeRefused proves that the caller learns which topic filters the broker refused, and why.
func TestClientSubscribeRefused(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{Handler: HandlerFunc(ignore)}, accepted)
		results, failure := subscribing(func() ([]Result, error) {
			return client.Subscribe(t.Context(), Subscription{Filter: "a"}, Subscription{Filter: "b"})
		})

		broker.Receive()
		broker.Send(wire.Packet(0x90, wire.U16(1), wire.Properties(wire.Property(0x1F, wire.Data("no"))), []byte{0, 0x87}))

		err := <-failure
		require.EqualError(t, err, `broker refused the subscription to "b": Not authorized (0x87): "no"`)
		assertReason(t, packet.NotAuthorized, err)
		assert.Equal(t, []Result{{Reason: "no"}, {Reason: "no", Code: packet.NotAuthorized}}, *results)
	})
}

// TestClientUnsubscribe proves the exchange for the end of subscriptions in both versions.
func TestClientUnsubscribe(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		sent, answer []byte
		want         []Result
		failure      string
		version      Version
	}{
		{
			"5.0", wire.Packet(0xA2, wire.U16(1), wire.Properties(), wire.Data("a"), wire.Data("b")),
			wire.Packet(0xB0, wire.U16(1), wire.Properties(), []byte{0x11, 0x87}),
			[]Result{{Code: packet.NoSubscriptionExisted}, {Code: packet.NotAuthorized}},
			`broker refused to end the subscription to "b": Not authorized (0x87)`, V5,
		},
		{
			"3.1.1", wire.Packet(0xA2, wire.U16(1), wire.Data("a"), wire.Data("b")), wire.Packet(0xB0, wire.U16(1)),
			[]Result{{}, {}},
			"", V311,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, broker := opened(t, Config{Version: test.version}, acceptedIn(test.version))
				results, failure := subscribing(func() ([]Result, error) { return client.Unsubscribe(t.Context(), "a", "b") })

				broker.Expect(test.sent)
				broker.Send(test.answer)

				err := <-failure
				if test.failure == "" {
					require.NoError(t, err)
				} else {
					require.EqualError(t, err, test.failure)
				}

				assert.Equal(t, test.want, *results)
			})
		})
	}
}

// TestClientSubscribeMistake proves that a request with a mistake fails without a connection.
func TestClientSubscribeMistake(t *testing.T) {
	t.Parallel()

	config := Config{Version: V311, Handler: HandlerFunc(ignore)}
	client := clientFor(t, wire.NewNetwork(t), config)
	good := Subscription{Filter: "a"}

	tests := []struct {
		want          error
		name          string
		subscriptions []Subscription
	}{
		{packet.ErrProtocol, "no topic filter", nil},
		{packet.ErrMalformed, "topic filter", []Subscription{good, {Filter: "a/#/b"}}},
		{ErrUnsupported, "option of 5.0", []Subscription{good, {Filter: "a", NoLocal: true}}},
		{ErrUnsupported, "identifier", []Subscription{good, {Filter: "a", Identifier: 1}}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			results, err := client.Subscribe(t.Context(), test.subscriptions...)
			require.ErrorIs(t, err, test.want)
			assert.Nil(t, results)
		})
	}

	_, err := client.Unsubscribe(t.Context())
	require.ErrorIs(t, err, packet.ErrProtocol)
	_, err = client.Unsubscribe(t.Context(), "")
	require.ErrorIs(t, err, packet.ErrMalformed)

	publisher := clientFor(t, wire.NewNetwork(t), Config{})

	_, err = publisher.Subscribe(t.Context(), good)
	require.ErrorIs(t, err, ErrConfig, "nobody takes the messages")
}

// TestClientSubscribeUnsupported proves that a subscription fails when the connection turns out not to carry
// it, and that there are then no results.
func TestClientSubscribeUnsupported(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{Handler: HandlerFunc(ignore)}, acceptedWith(wire.Property(0x29, []byte{0})))
		results, failure := subscribing(func() ([]Result, error) {
			return client.Subscribe(t.Context(), Subscription{Filter: "a"}, Subscription{Filter: "b", Identifier: 1})
		})

		broker.Receive()
		broker.Send(wire.Packet(0x90, wire.U16(1), wire.Properties(), []byte{0}))
		require.ErrorIs(t, <-failure, ErrUnsupported)
		assert.Nil(t, *results)
	})
}

// TestClientSubscribeGivesUp proves that the end of the context ends the call, and that a request that was not
// sent is withdrawn.
func TestClientSubscribeGivesUp(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		network := wire.NewNetwork(t)
		client := clientFor(t, network, Config{Handler: HandlerFunc(ignore)})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)

		defer cancel()

		_, err := client.Subscribe(ctx, Subscription{Filter: "a"})
		require.ErrorIs(t, err, context.DeadlineExceeded)

		_, err = client.Subscribe(ctx, Subscription{Filter: "b"})
		require.ErrorIs(t, err, context.DeadlineExceeded)

		broker := accept(t, network, start(func() error { return client.Connect(t.Context()) }), accepted)
		assertUsable(t, client, broker)
	})
}

// TestClientSubscribeGivesUpAfterAnAnswer proves that no refusal is lost when the context ends between two answers.
// The call returns the one that came before, and the application gets the later one.
func TestClientSubscribeGivesUpAfterAnAnswer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var reports []error

		client, broker := opened(t, Config{
			Handler: HandlerFunc(ignore), OnError: func(err error) { reports = append(reports, err) },
		}, accepted)
		ctx, cancel := context.WithCancel(t.Context())
		results, failure := subscribing(func() ([]Result, error) {
			return client.Subscribe(ctx, Subscription{Filter: "a"}, Subscription{Filter: "b", Identifier: 1})
		})

		broker.Receive()
		broker.Receive()
		broker.Send(wire.Packet(0x90, wire.U16(1), wire.Properties(), []byte{0x87}))
		synctest.Wait()
		cancel()

		err := <-failure
		require.ErrorIs(t, err, context.Canceled)
		assertReason(t, packet.NotAuthorized, err)
		assert.Nil(t, *results)
		assert.Empty(t, reports)

		broker.Send(wire.Packet(0x90, wire.U16(2), wire.Properties(), []byte{0x97}))
		synctest.Wait()
		require.Len(t, reports, 1)
		assertReason(t, packet.QuotaExceeded, reports[0])
	})
}

// TestClientSubscribeClosed proves that Disconnect ends the calls that wait, and that later ones fail.
func TestClientSubscribeClosed(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := clientFor(t, wire.NewNetwork(t), Config{Handler: HandlerFunc(ignore)})
		results, failure := subscribing(func() ([]Result, error) {
			return client.Subscribe(t.Context(), Subscription{Filter: "a"})
		})

		synctest.Wait()
		require.NoError(t, client.Disconnect(t.Context()))
		require.ErrorIs(t, <-failure, ErrClosed)
		assert.Nil(t, *results)

		_, err := client.Unsubscribe(t.Context(), "a")
		require.ErrorIs(t, err, ErrClosed)
	})
}
