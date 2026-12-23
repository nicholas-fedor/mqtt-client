// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"net"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestConnectFallsBack proves that the client uses 3.1.1 after a broker has refused 5.0, in either form
// of that refusal, and that it does not try 5.0 again.
func TestConnectFallsBack(t *testing.T) {
	t.Parallel()

	for name, refusal := range map[string][]byte{"5.0": refusedV5, "3.1.1": refusedV311} {
		t.Run("refusal in the format of "+name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, network, result := connecting(t, Config{ClientID: "c"})

				broker := network.Accept()
				broker.Expect(connect(60, "c"))
				broker.Send(refusal)
				broker.ExpectClose()

				broker = network.Accept()
				broker.Expect(connect311(60, "c"))
				broker.Send(accepted311)
				require.NoError(t, <-result)

				connection, _ := client.Connection()
				assert.Equal(t, V311, connection.Version)
				assert.Equal(t, V311, client.opener.version)
			})
		})
	}
}

// TestConnectDoesNotFallBack proves that only a refusal of the version makes the client try 3.1.1, and
// that it never leaves the version of the configuration.
func TestConnectDoesNotFallBack(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		answer []byte
		config Config
	}{
		{"other refusal", refusedWith(0x87), Config{}},
		{"5.0 only", refusedV5, Config{Version: V5}},
		{"3.1.1 only", refusedV311, Config{Version: V311}},
		{"connection closed", nil, Config{}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				_, network, result := connecting(t, test.config)

				broker := network.Accept()
				broker.Receive()

				if test.answer != nil {
					broker.Send(test.answer)
				}

				broker.Close()
				require.Error(t, <-result)
			})
		})
	}
}

// TestConnectRefusedTwice proves that the caller learns what the broker says about 3.1.1 once it has
// refused 5.0.
func TestConnectRefusedTwice(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, network, result := connecting(t, Config{})

		for _, refusal := range [][]byte{refusedV5, {0x20, 2, 0, 5}} {
			broker := network.Accept()
			broker.Receive()
			broker.Send(refusal)
			broker.ExpectClose()
		}

		assertReason(t, packet.NotAuthorized, <-result)
	})
}

// TestConnectNeedsV5 proves that the client reports an option that 3.1.1 does not have, together with
// the refusal of 5.0, and does not connect without the option.
func TestConnectNeedsV5(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, network, result := connecting(t, Config{UserProperties: []UserProperty{{Key: "k", Value: "v"}}})

		broker := network.Accept()
		broker.Receive()
		broker.Send(refusedV5)

		err := <-result
		require.ErrorIs(t, err, ErrUnsupported)
		assertReason(t, packet.UnsupportedProtocolVersion, err)
	})
}

// TestConnectTimeout proves that a broker that stays silent cannot hold up the client, and that the
// error says which limit has passed.
func TestConnectTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want    error
		name    string
		config  Config
		context time.Duration
	}{
		{os.ErrDeadlineExceeded, "configuration", Config{ConnectTimeout: 5 * time.Second}, time.Minute},
		{os.ErrDeadlineExceeded, "default", Config{}, time.Minute},
		{context.DeadlineExceeded, "context", Config{}, time.Second},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				network := wire.NewNetwork(t)
				client := clientFor(t, network, test.config)
				begin := time.Now()

				ctx, cancel := context.WithTimeout(t.Context(), test.context)
				defer cancel()

				result := start(func() error { return client.Connect(ctx) })
				broker := network.Accept()
				broker.Receive()
				broker.Expect(normalEnd)
				broker.ExpectClose()

				err := <-result
				require.ErrorIs(t, err, test.want)
				require.ErrorIs(t, err, errNoAnswer)
				assert.Equal(t, min(client.config.ConnectTimeout, test.context), time.Since(begin))
			})
		})
	}
}

// TestConnectDialError proves that the error of the dial function reaches the caller.
func TestConnectDialError(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := clientFor(t, wire.NewNetwork(t), Config{})
		client.config.Dial = func(context.Context, string, string) (net.Conn, error) { return nil, errStub }

		require.ErrorIs(t, client.Connect(t.Context()), errStub)
	})
}

// TestConnectAsksForCredentials proves that the function for the credentials runs for each connection,
// and that its error ends the attempt before the client dials.
func TestConnectAsksForCredentials(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		network := wire.NewNetwork(t)
		client := clientFor(t, network, Config{Credentials: func(context.Context) (Credentials, error) {
			calls++
			if calls == 1 {
				return Credentials{}, errStub
			}

			return Credentials{Username: "u", Password: []byte("p")}, nil
		}})

		require.ErrorIs(t, client.Connect(t.Context()), errStub)

		go func() { _ = client.Connect(t.Context()) }()

		network.Accept().Expect(wire.Packet(
			0x10, wire.Data("MQTT"), []byte{5, 0xC2}, wire.U16(60), wire.Properties(receiveMaximum), wire.Data("c"),
			wire.Data("u"), wire.Data("p"),
		))
	})
}

// TestConnectKeepsTheClientID proves that the client goes on with the client identifier that the broker
// or the client itself chose.
func TestConnectKeepsTheClientID(t *testing.T) {
	t.Parallel()

	t.Run("5.0", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			network := wire.NewNetwork(t)
			client := clientFor(t, network, Config{})
			client.opener.clientID = ""
			result := start(func() error { return client.Connect(t.Context()) })

			broker := network.Accept()
			broker.Expect(connect(60, ""))
			broker.Send(acceptedWith(wire.Property(0x12, wire.Data("chosen"))))
			require.NoError(t, <-result)
			assert.Equal(t, "chosen", client.opener.clientID)
		})
	})

	t.Run("3.1.1", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			network := wire.NewNetwork(t)
			client := clientFor(t, network, Config{Version: V311})
			client.opener.clientID = ""
			result := start(func() error { return client.Connect(t.Context()) })

			broker := network.Accept()
			request := broker.Receive()
			broker.Send(accepted311)
			require.NoError(t, <-result)
			assert.Regexp(t, "^[0-9a-zA-Z]{23}$", client.opener.clientID)
			assert.Equal(t, connect311(60, client.opener.clientID), request)
		})
	})

	for name, version := range map[string]Version{"5.0": V5, "3.1.1": V311} {
		t.Run("lasting session in "+name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				network := wire.NewNetwork(t)
				client := clientFor(t, network, lasting(Config{Version: version}))
				client.opener.clientID = ""
				result := start(func() error { return client.Connect(t.Context()) })

				// The broker can have a session for the client identifier already.
				broker := network.Accept()
				request := broker.Receive()
				broker.Close()

				assert.Equal(t, connectTo(version, client.opener.clientID), request)
				assert.Regexp(t, "^[0-9a-zA-Z]{23}$", client.opener.clientID)

				broker = network.Accept()
				broker.Expect(request)
				broker.Send(acceptedIn(version))
				require.NoError(t, <-result)
			})
		})
	}
}

// TestConnectWaitsForTheAuthenticator proves that a connection does not begin an exchange while another
// one is under way.
func TestConnectWaitsForTheAuthenticator(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := clientFor(t, wire.NewNetwork(t), Config{Authenticator: new(stubAuthenticator)})
		require.NoError(t, client.opener.exchanger.begin(t.Context()))

		require.ErrorIs(t, client.Connect(t.Context()), os.ErrDeadlineExceeded)
	})
}

// TestOpenAfterTheContext proves that a connection does not count when the context ended while the broker
// accepted it.
func TestOpenAfterTheContext(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		network := wire.NewNetwork(t)
		client := clientFor(t, network, Config{Authenticator: &cancelingAuthenticator{cancel: cancel}})
		result := start(func() error { return client.Connect(ctx) })

		broker := network.Accept()
		broker.Receive()
		broker.Send(acceptedWith(wire.Property(0x15, wire.Data("STUB"))))
		require.ErrorIs(t, <-result, context.Canceled)
		broker.ExpectClose()
	})
}

// cancelingAuthenticator ends the context of the caller at the last moment.
type cancelingAuthenticator struct {
	stubAuthenticator

	cancel context.CancelFunc
}

// Finish ends the context.
func (c *cancelingAuthenticator) Finish(context.Context, []byte) error {
	c.cancel()

	return nil
}

// TestConnectOverTCP proves that the client connects over TCP without a dial function [MQTT-4.2.0-1] in 5.0
// and [MQTT-7.1.2-1] in 3.1.1.
func TestConnectOverTCP(t *testing.T) {
	t.Parallel()

	listener, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	t.Cleanup(func() { assert.NoError(t, listener.Close()) })

	go func() {
		conn, failure := listener.Accept()
		if !assert.NoError(t, failure) {
			return
		}

		broker := wire.NewBroker(t, conn)
		assert.Equal(t, connect(60, "c"), broker.Receive())
		broker.Send(accepted)
		assert.Equal(t, normalEnd, broker.Receive())
		broker.Close()
	}()

	client, err := New(Config{Address: listener.Addr().String(), ClientID: "c"})
	require.NoError(t, err)
	require.NoError(t, client.Connect(t.Context()))
	require.NoError(t, client.Disconnect(t.Context()))
}

// TestConnectDiscardsAnUnknownSession proves that the client does not go on with a session that it knows nothing
// about. It closes that connection [MQTT-3.2.2-4], has the broker discard the session with a clean start, and then
// begins with a new one. That is [MQTT-3.1.2-4] in 5.0 and [MQTT-3.1.2-6] in 3.1.1.
func TestConnectDiscardsAnUnknownSession(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want    error
		name    string
		message []byte
		answer  []byte
		version Version
	}{
		{nil, "new session", published(0x32, "t", 1, "p"), accepted, V5},
		{nil, "new session in 3.1.1", message311(0x32, "t", 1, "p"), accepted311, V311},
		{errUnknownSession, "broker that does not discard it", published(0x32, "t", 1, "p"), resumed, V5},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				_, network, result := connecting(t, lasting(Config{Version: test.version, Will: &Will{Topic: "w"}}))

				// The broker is busy sending when it gets the DISCONNECT packet, which withdraws the will.
				broker := network.Accept()
				broker.Receive()
				broker.Send(resumedIn(test.version), test.message)
				broker.Expect(normalEnd)
				broker.Close()
				visit(t, network, test.version)

				broker = network.Accept()
				broker.Receive()
				broker.Send(test.answer)

				if test.want == nil {
					require.NoError(t, <-result)

					return
				}

				broker.Expect(normalEnd)
				broker.Close()
				require.ErrorIs(t, <-result, test.want)
			})
		})
	}
}

// TestConnectCannotDiscard proves that the caller learns why the broker did not discard an unknown session.
func TestConnectCannotDiscard(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, network, result := connecting(t, lasting(Config{}))

		broker := network.Accept()
		broker.Receive()
		broker.Send(resumed)
		broker.Expect(normalEnd)
		broker.Close()

		broker = network.Accept()
		broker.Receive()
		broker.Send(refusedWith(0x87))

		err := <-result
		require.ErrorContains(t, err, "unknown session")
		assertReason(t, packet.NotAuthorized, err)
	})
}

// TestConnectAdoptsASession proves that the client goes on with an unknown session when the application asks for
// that.
func TestConnectAdoptsASession(t *testing.T) {
	t.Parallel()

	for name, version := range map[string]Version{"5.0": V5, "3.1.1": V311} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				handler, handled := handling(t, 0)
				_, network, result := connecting(t, lasting(Config{Version: version, AdoptSession: true, Handler: handler}))
				broker := again(t, network, version, resumedIn(version))
				require.NoError(t, <-result)

				broker.Send(publishedIn(version, 0x32, "t", 1, "p"))

				broker.Expect([]byte{0x40, 2, 0, 1})
				assert.Len(t, handled(), 1)
			})
		})
	}
}

// TestConnectLeavesASilentBroker proves that a broker that does not close an unwanted connection holds the
// client up for a second at most.
func TestConnectLeavesASilentBroker(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, network, _ := connecting(t, lasting(Config{}))
		broker := network.Accept()
		broker.Receive()
		broker.Send(resumed)
		begin := time.Now()

		network.Accept()
		assert.Equal(t, time.Second, time.Since(begin))
	})
}
