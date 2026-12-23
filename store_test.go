// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/filestore"
	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
)

// The store of the module is one that the client can use.
var _ Store = (*filestore.Store)(nil)

// unanswered returns the store of a client that has stopped before the broker acknowledged a message at QoS 1.
func unanswered(t *testing.T) *memory {
	t.Helper()

	store := new(memory)
	client, network, result := connecting(t, lasting(Config{Store: store}))
	broker := accept(t, network, result, accepted)

	_, err := client.PublishAsync(t.Context(), Message{Topic: "t", Payload: []byte("p"), QoS: AtLeastOnce})
	require.NoError(t, err)
	broker.Expect(published(0x32, "t", 1, "p"))

	result = start(func() error { return client.Disconnect(t.Context()) })
	broker.Expect(normalEnd)
	broker.Close()
	require.NoError(t, <-result)
	require.Equal(t, []string{"client", "message/1"}, store.keys())

	return store
}

// TestStoreKeepsTheSession proves that a new client goes on with the session of an earlier one. The client
// identifier belongs to the session, in both versions [MQTT-3.1.3-2].
func TestStoreKeepsTheSession(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := unanswered(t)

		network := wire.NewNetwork(t)
		client, err := New(lasting(Config{Store: store, Dial: network.Dial}))
		require.NoError(t, err)

		result := start(func() error { return client.Connect(t.Context()) })
		broker := again(t, network, V5, resumed)
		require.NoError(t, <-result)
		broker.Expect(published(0x3A, "t", 1, "p"))
		broker.Send([]byte{0x40, 2, 0, 1})
		synctest.Wait()
		assert.Equal(t, []string{"client"}, store.keys())

		result = start(func() error { return client.Disconnect(t.Context()) })
		broker.Expect(normalEnd)
		broker.Close()
		require.NoError(t, <-result)
	})
}

// TestStoreCleanStart proves that a clean start discards the stored session, also that of another client. The
// messages in it are not sent.
func TestStoreCleanStart(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := unanswered(t)
		client, network, result := connecting(t, lasting(Config{Store: store, CleanStart: true, ClientID: "d"}))

		assert.Empty(t, store.keys())

		broker := network.Accept()
		broker.Expect(connectTo(V5, "d"))
		broker.Send(accepted)
		require.NoError(t, <-result)

		publishing(t.Context(), client, Message{Topic: "new"})

		broker.Expect(published(0x30, "new", 0, ""))
	})
}

// TestStoreCleanStartKeepsTheClientID proves that a clean start without a client identifier in the configuration goes
// on with the stored one, so that the broker discards its part of the session as well.
func TestStoreCleanStartKeepsTheClientID(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := unanswered(t)
		network := wire.NewNetwork(t)
		client, err := New(lasting(Config{Store: store, CleanStart: true, Dial: network.Dial}))
		require.NoError(t, err)
		assert.Empty(t, store.keys())

		result := start(func() error { return client.Connect(t.Context()) })
		broker := again(t, network, V5, resumed)
		broker.Expect(normalEnd)
		broker.Close()
		visit(t, network, V5)

		broker = again(t, network, V5, accepted)
		require.NoError(t, <-result)

		result = start(func() error { return client.Disconnect(t.Context()) })
		broker.Expect(normalEnd)
		broker.Close()
		require.NoError(t, <-result)
	})
}

// TestStoreRefused proves that a client does not start with a session that it cannot read, or with that of another
// client identifier [MQTT-3.1.3-2].
func TestStoreRefused(t *testing.T) {
	t.Parallel()

	stored := map[string][]byte{"client": []byte("\x01c")}

	tests := []struct {
		want   error
		store  *memory
		name   string
		config Config
	}{
		{errStub, &memory{loading: errStub}, "error of the store", Config{}},
		{errStub, &memory{records: stored, applying: errStub}, "error of a clean start", Config{CleanStart: true}},
		{nil, &memory{records: map[string][]byte{"other": {1}}}, "unknown record", Config{}},
		{ErrConfig, &memory{records: stored}, "another client", Config{ClientID: "d"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			test.config.Address = "broker"
			test.config.SessionExpiry = time.Minute
			test.config.Store = test.store

			_, err := New(test.config)
			require.Error(t, err)

			if test.want != nil {
				require.ErrorIs(t, err, test.want)
			}
		})
	}
}

// TestStoreFails proves that the client sends no packet whose promise it could not store. It closes the
// connection instead, and sends the packet once the store works again.
func TestStoreFails(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var reason error

		store := new(memory)
		client, network, result := connecting(t, lasting(Config{
			Store: store, OnDisconnect: func(err error) { reason = err },
		}))
		broker := accept(t, network, result, accepted)

		synctest.Wait()
		store.fail(errStub)

		result = publishing(t.Context(), client, Message{Topic: "t", Payload: []byte("p"), QoS: AtLeastOnce})

		broker.ExpectClose()
		synctest.Wait()
		require.ErrorIs(t, reason, errStub)
		require.ErrorIs(t, reason, ErrConnectionLost)
		store.fail(nil)

		broker = again(t, network, V5, resumed)
		broker.Expect(published(0x3A, "t", 1, "p"))
		assert.Equal(t, []string{"client", "message/1"}, store.keys())
		broker.Send([]byte{0x40, 2, 0, 1})
		require.NoError(t, <-result)
	})
}

// TestStoreFailsForAnAnswer proves that an error of the store closes the connection on which the message arrived,
// in 3.1.1 [MQTT-4.8.0-2]. The broker gets no answer.
func TestStoreFailsForAnAnswer(t *testing.T) {
	t.Parallel()

	for name, version := range map[string]Version{"5.0": V5, "3.1.1": V311} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				store := new(memory)
				config := lasting(Config{Version: version, Store: store, Handler: HandlerFunc(ignore)})
				_, network, result := connecting(t, config)
				broker := accept(t, network, result, acceptedIn(version))

				synctest.Wait()
				store.fail(errStub)

				broker.Send(publishedIn(version, 0x34, "t", 1, "p"))

				broker.ExpectClose()
			})
		})
	}
}

// TestStoreWithoutAConnection proves that a message at QoS 2 that the application acknowledges without a
// connection is stored at once, so that it does not reach a later client again.
func TestStoreWithoutAConnection(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := new(memory)
		deliveries, config := received()
		config.SessionExpiry = time.Minute
		config.Store = store
		config.Retry = func(int, error) (time.Duration, bool) { return time.Hour, true }
		client, network, result := connecting(t, config)
		broker := accept(t, network, result, accepted)

		broker.Send(published(0x34, "t", 7, "p"))

		delivery := <-deliveries

		broker.Close()
		synctest.Wait()
		delivery.Ack()
		synctest.Wait()
		assert.Equal(t, []string{"client", "delivery/7"}, store.keys())
		require.NoError(t, client.Disconnect(t.Context()))

		_, network, result = connecting(t, config)
		broker = again(t, network, V5, resumed)
		require.NoError(t, <-result)
		broker.Send(published(0x3C, "t", 7, "p"))
		broker.Expect([]byte{0x50, 2, 0, 7})
		assert.Empty(t, deliveries)
	})
}

// TestStoreFailsWithoutAConnection proves that the application learns of an error of the store between two
// connections, and that the client stores the change later.
func TestStoreFailsWithoutAConnection(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var failure error

		store := new(memory)
		deliveries, config := received()
		config.SessionExpiry = time.Minute
		config.Store = store
		config.Retry = func(int, error) (time.Duration, bool) { return time.Hour, true }
		config.OnError = func(err error) { failure = err }
		client, network, result := connecting(t, config)
		broker := accept(t, network, result, accepted)

		broker.Send(published(0x34, "t", 7, "p"))

		delivery := <-deliveries

		broker.Close()
		synctest.Wait()
		store.fail(errStub)
		delivery.Ack()
		synctest.Wait()
		require.ErrorIs(t, failure, errStub)
		assert.Equal(t, []string{"client"}, store.keys())

		store.fail(nil)
		require.NoError(t, client.Disconnect(t.Context()))
		assert.Equal(t, []string{"client", "delivery/7"}, store.keys())
	})
}

// TestStoreFailsAtTheEnd proves that the application learns when the last changes are lost.
func TestStoreFailsAtTheEnd(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := new(memory)
		events := new(record)
		client, network, result := connecting(t, events.watching(Config{SessionExpiry: time.Minute, Store: store}))
		broker := accept(t, network, result, accepted)

		publishing(t.Context(), client, Message{Topic: "t", QoS: AtLeastOnce})

		broker.Receive()
		store.fail(errStub)
		broker.Send([]byte{0x40, 2, 0, 1})
		broker.ExpectClose()
		synctest.Wait()
		require.NoError(t, client.Disconnect(t.Context()))

		calls, _ := events.all()
		assert.Equal(t, []string{
			"present: false", "lost: connection lost: storing the session: stub", "error: storing the session: stub",
			"error: storing the session: stub",
		}, calls)
	})
}
