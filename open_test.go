// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/wire"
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

// TestConnectNeedsV5 proves that the client reports a login that 3.1.1 does not have, together with the refusal of 5.0,
// and does not connect without the login.
func TestConnectNeedsV5(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, network, result := connecting(t, Config{Password: Secret("token")})

		broker := network.Accept()
		broker.Receive()
		broker.Send(refusedV5)

		err := <-result
		require.EqualError(t, err, "broker refused the connection: Unsupported Protocol Version (0x84), and the "+
			"configuration needs MQTT 5.0: writing CONNECT: not supported by MQTT 3.1.1: a password without a user name")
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
				require.ErrorContains(t, err, "broker did not answer the CONNECT packet")
				assert.Equal(t, min(client.config.ConnectTimeout, test.context), time.Since(begin))
			})
		})
	}
}

// TestConnectTimeoutOfTLS proves that a broker that stays silent in the TLS handshake cannot hold up the client either. The
// error gives no hint then, because the client has ended the connection.
func TestConnectTimeoutOfTLS(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		dial := func(context.Context, string, string) (net.Conn, error) {
			client, broker := net.Pipe()

			go func() { _, _ = io.Copy(io.Discard, broker) }()

			return client, nil
		}
		client, err := New(Config{Dial: dial, TLS: &tls.Config{ServerName: "example.com"}, Retry: NoRetry})
		require.NoError(t, err)

		require.EqualError(t, client.Connect(t.Context()),
			"no connection after 30s: i/o timeout: TLS handshake: context deadline exceeded")
	})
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

				broker = network.Accept()
				broker.Expect(request)
				broker.Send(acceptedIn(version))
				require.NoError(t, <-result)
				assert.Regexp(t, "^[0-9a-zA-Z]{23}$", client.opener.clientID)
				assert.Equal(t, connectTo(version, client.opener.clientID), request)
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
		require.NoError(t, client.opener.exchanger.Begin(t.Context()))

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

// hangUp closes the end of a server without an answer. It takes what the client sends, because closing would turn into a
// reset otherwise.
func hangUp(conn *net.TCPConn) {
	_ = conn.CloseWrite()
	_, _ = io.Copy(io.Discard, conn)
}

// serveTCP returns the address of a server that acts on one connection after the other, and closes each one afterwards.
func serveTCP(t *testing.T, acts ...func(conn *net.TCPConn)) string {
	t.Helper()

	listener, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	done := make(chan struct{})

	t.Cleanup(func() {
		assert.NoError(t, listener.Close())
		<-done
	})

	go func() {
		defer close(done)

		for _, act := range acts {
			accepted, failure := listener.Accept()
			if !assert.NoError(t, failure) {
				return
			}

			conn, ok := accepted.(*net.TCPConn)
			if assert.True(t, ok) {
				act(conn)
			}

			_ = accepted.Close()
		}
	}()

	return listener.Addr().String()
}

// TestConnectOverTCP proves that the client connects over TCP without a dial function [MQTT-4.2.0-1] in 5.0
// and [MQTT-7.1.2-1] in 3.1.1.
func TestConnectOverTCP(t *testing.T) {
	t.Parallel()

	address := serveTCP(t, func(conn *net.TCPConn) {
		broker := wire.NewBroker(t, conn)
		assert.Equal(t, connect(60, "c"), broker.Receive())
		broker.Send(accepted)
		assert.Equal(t, normalEnd, broker.Receive())
	})

	client, err := New(Config{Address: address, ClientID: "c"})
	require.NoError(t, err)
	require.NoError(t, client.Connect(t.Context()))
	require.NoError(t, client.Disconnect(t.Context()))
}

// TestConnectToTheWrongPort proves that the error names the likely mistake when the connection ends without an answer. A
// broker that restarts does the same, so the client can try again.
func TestConnectToTheWrongPort(t *testing.T) {
	t.Parallel()

	reset := func(conn *net.TCPConn) {
		_, _ = conn.Read(make([]byte, 1<<12))
		assert.NoError(t, conn.SetLinger(0))
	}

	tests := []struct {
		wrapped error
		tls     *tls.Config
		act     func(conn *net.TCPConn)
		name    string
		// want is the pattern of the whole text. The operating system describes a reset in words of its own.
		want string
	}{
		{
			nil, nil, hangUp, "closed without TLS",
			"broker may expect TLS: waiting for the CONNACK packet: broker closed the connection",
		},
		{
			nil, nil, reset, "reset without TLS",
			"broker may expect TLS: waiting for the CONNACK packet: reading a packet: read tcp .+",
		},
		{
			io.EOF, new(tls.Config), hangUp, "closed with TLS",
			"broker may not expect TLS: TLS handshake: broker closed the connection: EOF",
		},
		{nil, new(tls.Config), reset, "reset with TLS", "broker may not expect TLS: TLS handshake: read tcp .+"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			client, err := New(Config{Address: serveTCP(t, test.act), TLS: test.tls, Retry: NoRetry})
			require.NoError(t, err)

			err = client.Connect(t.Context())
			require.Error(t, err)
			assert.Regexp(t, "^"+test.want+"$", err.Error())
			assert.True(t, isPassing(err))

			if test.wrapped != nil {
				require.ErrorIs(t, err, test.wrapped)
			}
		})
	}
}

// TestConnectToAKnownPort proves that the client does not doubt its TLS setting once the broker has answered, even if it
// has not accepted the client.
func TestConnectToAKnownPort(t *testing.T) {
	t.Parallel()

	answer := func(packets ...[]byte) func(conn *net.TCPConn) {
		return func(conn *net.TCPConn) {
			broker := wire.NewBroker(t, conn)
			broker.Receive()
			broker.Send(packets...)
		}
	}

	tests := []struct {
		name, want string
		first      []byte
		config     Config
	}{
		{"refusal of 5.0", "", refusedV5, Config{}},
		{"unknown session", "discarding an unknown session: ", resumed, Config{ClientID: "c", SessionExpiry: time.Hour}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			test.config.Address = serveTCP(t, answer(test.first), answer())
			test.config.Retry = NoRetry

			client, err := New(test.config)
			require.NoError(t, err)
			require.EqualError(t, client.Connect(t.Context()),
				test.want+"waiting for the CONNACK packet: broker closed the connection")
		})
	}
}

// TestConnectToAKnownTLSPort proves that a finished TLS handshake counts as an answer too.
func TestConnectToAKnownTLSPort(t *testing.T) {
	t.Parallel()

	server := httptest.NewUnstartedServer(nil)
	server.StartTLS()
	t.Cleanup(server.Close)

	secure := func(conn *net.TCPConn) {
		_ = tls.Server(conn, &tls.Config{Certificates: server.TLS.Certificates}).HandshakeContext(t.Context())
	}
	address := serveTCP(t, secure, hangUp)
	client, err := New(Config{Address: address, TLS: &tls.Config{InsecureSkipVerify: true}, Retry: NoRetry})
	require.NoError(t, err)

	require.ErrorContains(t, client.Connect(t.Context()), "waiting for the CONNACK packet: ")
	require.EqualError(t, client.Connect(t.Context()), "TLS handshake: broker closed the connection: EOF")
}

// TestEndSessionAtAKnownPort proves that the client remembers an answer to the connection that ends a session.
func TestEndSessionAtAKnownPort(t *testing.T) {
	t.Parallel()

	refuse := func(conn *net.TCPConn) {
		broker := wire.NewBroker(t, conn)
		broker.Receive()
		broker.Send(refusedWith(0x87))
	}
	client, err := New(Config{
		Address: serveTCP(t, refuse, hangUp), ClientID: "c", SessionExpiry: time.Hour, Retry: NoRetry,
	})
	require.NoError(t, err)

	assertReason(t, packet.NotAuthorized, client.EndSession(t.Context()))
	require.EqualError(t, client.EndSession(t.Context()),
		"ending the session: waiting for the CONNACK packet: broker closed the connection")
}

// TestConnectWithTLSOverADialFunction proves that the client doubts its own TLS over any connection. The one of a dial
// function can have TLS already.
func TestConnectWithTLSOverADialFunction(t *testing.T) {
	t.Parallel()

	dial := func(context.Context, string, string) (net.Conn, error) {
		client, broker := net.Pipe()

		go func() {
			_, _ = broker.Read(make([]byte, 1<<12))
			_ = broker.Close()
		}()

		return client, nil
	}
	client, err := New(Config{Dial: dial, TLS: &tls.Config{ServerName: "example.com"}, Retry: NoRetry})
	require.NoError(t, err)
	require.EqualError(t, client.Connect(t.Context()),
		"broker may not expect TLS: TLS handshake: broker closed the connection: EOF")
}

// TestConnectToAPortWithoutMQTT proves that only an answer in MQTT shows that the TLS setting is right. After any other
// answer, the error still names the likely mistake when the next connection ends without one.
func TestConnectToAPortWithoutMQTT(t *testing.T) {
	t.Parallel()

	tests := []struct{ name, answer, want string }{
		{"TLS alert", "\x15\x03\x03\x00\x02\x02\x0a", "broker expects TLS: "},
		{"HTTP", "HTTP/1.1 400 Bad Request", "server does not speak MQTT: "},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			answer := func(conn *net.TCPConn) {
				_, _ = conn.Write([]byte(test.answer))
				hangUp(conn)
			}
			client, err := New(Config{Address: serveTCP(t, answer, hangUp), Retry: NoRetry})
			require.NoError(t, err)

			require.ErrorContains(t, client.Connect(t.Context()), test.want)
			require.EqualError(t, client.Connect(t.Context()),
				"broker may expect TLS: waiting for the CONNACK packet: broker closed the connection")
		})
	}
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
