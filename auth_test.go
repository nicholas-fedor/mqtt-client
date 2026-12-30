// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/order"
	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// authenticated returns the bytes of a CONNACK packet that ends an enhanced authentication.
func authenticated() []byte {
	return acceptedWith(wire.Property(0x15, wire.Data("STUB")), wire.Property(0x16, wire.Data("last")))
}

// TestAuthentication proves that the client answers the challenges of the broker [MQTT-4.12.0-3] with
// its own method [MQTT-4.12.0-5], sends nothing else before the CONNACK packet [MQTT-3.1.2-30], and
// authenticates again on request [MQTT-4.12.1-1].
func TestAuthentication(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		authenticator := new(stubAuthenticator)
		client, network, result := connecting(t, Config{Authenticator: authenticator})

		broker := network.Accept()
		broker.Expect(connect(60, "c", wire.Property(0x15, wire.Data("STUB")), wire.Property(0x16, wire.Data("first"))))
		broker.Send(auth(0x18, "one"))
		broker.Expect(auth(0x18, "[one]"))
		broker.Send(auth(0x18, "two"))
		broker.Expect(auth(0x18, "[two]"))
		broker.Send(authenticated())
		require.NoError(t, <-result)
		assert.Equal(t, []string{"start ", "continue one", "continue two", "finish last"}, authenticator.calls)

		authenticator.calls = nil
		result = start(func() error { return client.Reauthenticate(t.Context()) })

		broker.Expect(auth(0x19, "first"))
		broker.Send(auth(0x18, "one"))
		broker.Expect(auth(0x18, "[one]"))
		broker.Send(auth(0, "last"))
		require.NoError(t, <-result)
		assert.Equal(t, []string{"start ", "continue one", "finish last"}, authenticator.calls)

		// A success can come without properties.
		result = start(func() error { return client.Reauthenticate(t.Context()) })

		broker.Expect(auth(0x19, "first"))
		broker.Send([]byte{0xF0, 0})
		require.NoError(t, <-result)
	})
}

// TestAuthenticationFails proves that a failed authentication ends the attempt to connect.
func TestAuthenticationFails(t *testing.T) {
	t.Parallel()

	otherMethod := wire.Packet(0xF0, []byte{0x18}, wire.Properties(wire.Property(0x15, wire.Data("X"))))

	tests := []struct {
		want             error
		name             string
		fails            string
		answer, farewell []byte
	}{
		{errStub, "first data", "start", nil, nil},
		{errStub, "answer", "continue", auth(0x18, "one"), disconnect(0x80)},
		{errStub, "end", "finish", authenticated(), disconnect(0x80)},
		{
			packet.ErrMalformed,
			"answer above the limit of the protocol",
			"",
			auth(0x18, strings.Repeat("x", 65535)),
			disconnect(0x80),
		},
		{packet.ErrProtocol, "other method", "", otherMethod, disconnect(0x82)},
		{packet.ErrProtocol, "success without the method", "", accepted, disconnect(0x82)},
		{packet.ErrProtocol, "success in an AUTH packet", "", auth(0, "last"), disconnect(0x82)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				authenticator := &stubAuthenticator{err: map[string]error{test.fails: errStub}}
				_, network, result := connecting(t, Config{Authenticator: authenticator})

				if test.answer != nil {
					broker := network.Accept()
					broker.Receive()
					broker.Send(test.answer)

					if test.farewell != nil {
						broker.Expect(test.farewell)
					}

					broker.ExpectClose()
				}

				require.ErrorIs(t, <-result, test.want)
			})
		})
	}
}

// TestAuthenticationQuotesTheBroker proves that an error of the authenticator stays on one line. It can hold what the
// broker sent as a challenge or with the success.
func TestAuthenticationQuotesTheBroker(t *testing.T) {
	t.Parallel()

	authenticator := &stubAuthenticator{err: map[string]error{
		"continue": errors.New("server error: a\nb"), "finish": errors.New("server error: c\x1b"),
	}}
	exchanger := &exchanger{authenticator: authenticator, turn: order.NewTurn()}
	challenge := exchanger.packet(packet.ContinueAuthentication, nil)

	_, err := exchanger.answer(t.Context(), challenge)
	require.EqualError(t, err, `authentication: server error: a\nb`)
	require.EqualError(t, exchanger.finish(t.Context(), nil), `authentication: server error: c\x1b`)
}

// TestReauthenticationFails proves that a failed re-authentication ends the connection
// [MQTT-4.12.1-2], and that the caller learns the reason.
func TestReauthenticationFails(t *testing.T) {
	t.Parallel()

	unspecified := disconnect(0x80)
	otherMethod := wire.Packet(0xF0, []byte{0}, wire.Properties(wire.Property(0x15, wire.Data("X"))))

	tests := []struct {
		want             error
		name             string
		fails            string
		answer, farewell []byte
	}{
		{errStub, "answer", "continue", auth(0x18, "one"), unspecified},
		{errStub, "end", "finish", auth(0, "last"), unspecified},
		{packet.ErrProtocol, "re-authentication by the broker", "", auth(0x19, "x"), disconnect(0x82)},
		{packet.ErrProtocol, "success with another method [MQTT-4.12.0-5]", "", otherMethod, disconnect(0x82)},
		{context.DeadlineExceeded, "no answer", "", nil, unspecified},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				authenticator := &stubAuthenticator{}
				client, broker := opened(t, Config{Authenticator: authenticator}, authenticated())
				authenticator.err = map[string]error{test.fails: errStub}

				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()

				result := start(func() error { return client.Reauthenticate(ctx) })
				broker.Expect(auth(0x19, "first"))

				if test.answer != nil {
					broker.Send(test.answer)
				}

				broker.Expect(test.farewell)
				broker.ExpectClose()

				err := <-result
				require.ErrorIs(t, err, test.want)
				require.ErrorIs(t, err, ErrConnectionLost)
				<-client.Done()
				require.ErrorIs(t, client.Err(), err)
			})
		})
	}
}

// TestReauthenticationFailsWithAClosedClient proves that the client stops when the error of the
// authenticator is itself an [ErrClosed], for example of another client.
func TestReauthenticationFailsWithAClosedClient(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		authenticator := &stubAuthenticator{}
		client, broker := opened(t, Config{Authenticator: authenticator}, authenticated())
		authenticator.err = map[string]error{"start": ErrClosed}
		result := start(func() error { return client.Reauthenticate(t.Context()) })

		broker.Expect(disconnect(0x80))
		broker.Close()
		require.ErrorIs(t, <-result, ErrConnectionLost)
		synctest.Wait()
		require.ErrorIs(t, client.Err(), ErrConnectionLost)
	})
}

// TestReauthenticationFailsToStart proves that the connection ends without an AUTH packet when the
// authenticator has nothing to send.
func TestReauthenticationFailsToStart(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		authenticator := &stubAuthenticator{}
		client, broker := opened(t, Config{Authenticator: authenticator}, authenticated())
		authenticator.err = map[string]error{"start": errStub}
		result := start(func() error { return client.Reauthenticate(t.Context()) })

		broker.Expect(disconnect(0x80))
		require.ErrorIs(t, <-result, errStub)
	})
}

// TestReauthenticateEndsWithTheConnection proves that a call does not outlive its connection, and that
// it returns the reason for the end.
func TestReauthenticateEndsWithTheConnection(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{Authenticator: new(stubAuthenticator)}, authenticated())
		result := start(func() error { return client.Reauthenticate(t.Context()) })

		broker.Expect(auth(0x19, "first"))
		broker.Send(disconnect(0x87))
		assertReason(t, packet.NotAuthorized, <-result)

		<-client.Done()
		require.ErrorIs(t, client.Reauthenticate(t.Context()), ErrClosed)
	})

	t.Run("disconnect", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			client, broker := opened(t, Config{Authenticator: new(stubAuthenticator)}, authenticated())
			result := start(func() error { return client.Reauthenticate(t.Context()) })

			broker.Expect(auth(0x19, "first"))

			go func() { _ = client.Disconnect(t.Context()) }()

			require.ErrorIs(t, <-result, ErrClosed)
			broker.Expect(normalEnd)
		})
	})
}

// TestReauthenticateWriteFails proves that a call whose write fails returns the reason of the broker, and that its end
// does not keep the client from that reason.
func TestReauthenticateWriteFails(t *testing.T) {
	t.Parallel()

	const takenOver = "connection lost: broker ended the connection: Session taken over (0x8E)"

	// tests holds how long the call can take, and its error. The broker answers after half a second.
	tests := map[string]struct {
		// text is the error of the call.
		text string
		// limit is the most time that the call has.
		limit time.Duration
	}{
		"waits": {takenOver, time.Minute},
		"ends":  {"connection lost: stub", drainTime / 4},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				authenticator := new(stubAuthenticator)
				client, broker := opened(t, Config{Authenticator: authenticator}, authenticated())
				deafen(t, client)

				authenticator.calls = nil

				ctx, cancel := context.WithTimeout(t.Context(), test.limit)
				defer cancel()

				result := start(func() error { return client.Reauthenticate(ctx) })

				time.Sleep(drainTime / 2)
				broker.Send(auth(0x18, "one"), disconnect(0x8E))
				require.EqualError(t, <-result, test.text)
				<-client.Done()
				assertReason(t, packet.SessionTakenOver, client.Err())
				assert.Equal(t, []string{"start "}, authenticator.calls)
			})
		})
	}
}

// TestReauthenticateWaitsForAFailedWrite proves that a call that waits for its turn does not start the authenticator
// after a failed write.
func TestReauthenticateWaitsForAFailedWrite(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		authenticator := new(stubAuthenticator)
		client, broker := opened(t, Config{Authenticator: authenticator}, authenticated())
		authenticator.calls = nil

		ctx, cancel := context.WithTimeout(t.Context(), drainTime/2)
		defer cancel()

		first := start(func() error { return client.Reauthenticate(ctx) })
		broker.Expect(auth(0x19, "first"))

		second := start(func() error { return client.Reauthenticate(t.Context()) })

		breakWrite(t, client)
		require.EqualError(t, <-first, "connection lost: stub")
		require.EqualError(t, <-second, "connection lost: stub")
		assert.Equal(t, []string{"start "}, authenticator.calls)

		broker.Send(disconnect(0x8E))
		<-client.Done()
		assertReason(t, packet.SessionTakenOver, client.Err())
	})
}

// TestReauthenticateWaits proves that only one exchange runs at a time.
func TestReauthenticateWaits(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{Authenticator: new(stubAuthenticator)}, authenticated())
		first := start(func() error { return client.Reauthenticate(t.Context()) })

		broker.Expect(auth(0x19, "first"))

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		require.ErrorIs(t, client.Reauthenticate(ctx), context.DeadlineExceeded)

		second := start(func() error { return client.Reauthenticate(t.Context()) })

		synctest.Wait()
		broker.Send(auth(0, "last"))
		require.NoError(t, <-first)
		broker.Expect(auth(0x19, "first"))
		broker.Send(auth(0, "last"))
		require.NoError(t, <-second)
	})
}

// TestReauthenticateNeedsAnAuthenticator proves that a client without a method never sends an AUTH
// packet [MQTT-4.12.0-7].
func TestReauthenticateNeedsAnAuthenticator(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)

		require.ErrorIs(t, client.Reauthenticate(t.Context()), ErrConfig)

		go func() { _ = client.Disconnect(t.Context()) }()

		broker.Expect(normalEnd)
	})
}

// TestReauthenticateAboveTheLimit proves that an AUTH packet above the size limit of the broker is not
// sent [MQTT-3.2.2-15].
func TestReauthenticateAboveTheLimit(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		answer := acceptedWith(wire.Property(0x15, wire.Data("STUB")), wire.Property(0x27, wire.U32(10)))
		client, broker := opened(t, Config{Authenticator: new(stubAuthenticator)}, answer)
		result := start(func() error { return client.Reauthenticate(t.Context()) })

		broker.Expect(disconnect(0x80))
		require.ErrorIs(t, <-result, ErrTooLarge)
	})
}
