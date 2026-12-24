// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"crypto/tls"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// namelessAuthenticator has a method without a name.
type namelessAuthenticator struct{ stubAuthenticator }

// Method returns no name.
func (n *namelessAuthenticator) Method() string {
	return ""
}

// TestConfigDefaults proves the values of the options that are not set.
func TestConfigDefaults(t *testing.T) {
	t.Parallel()

	client, err := New(Config{Address: "broker"})
	require.NoError(t, err)
	assert.Equal(t, time.Minute, client.config.KeepAlive)
	assert.Equal(t, 30*time.Second, client.config.ConnectTimeout)
	assert.Equal(t, 10*time.Second, client.config.PingTimeout)
	assert.Equal(t, 64<<20, client.config.MaximumQueueSize)
}

// TestConfigAddress proves that an address gets the default port when it has none.
func TestConfigAddress(t *testing.T) {
	t.Parallel()

	tests := []struct {
		address, plain, secured, host string
	}{
		{"broker", "broker:1883", "broker:8883", "broker"},
		{"broker:", "broker:1883", "broker:8883", "broker"},
		{"broker:99", "broker:99", "broker:99", "broker"},
		{"::1", "[::1]:1883", "[::1]:8883", "::1"},
		{"[::1]", "[::1]:1883", "[::1]:8883", "::1"},
		{"[::1]:99", "[::1]:99", "[::1]:99", "::1"},
	}

	for _, test := range tests {
		t.Run(test.address, func(t *testing.T) {
			t.Parallel()

			client, err := New(Config{Address: test.address})
			require.NoError(t, err)
			assert.Equal(t, test.plain, client.config.Address)

			given := new(tls.Config)
			client, err = New(Config{Address: test.address, TLS: given})
			require.NoError(t, err)
			assert.Equal(t, test.secured, client.config.Address)
			assert.Equal(t, test.host, client.config.TLS.ServerName)
			assert.Empty(t, given.ServerName, "the configuration of the caller stays as it is")

			client, err = New(Config{Address: test.address, TLS: &tls.Config{ServerName: "other"}})
			require.NoError(t, err)
			assert.Equal(t, "other", client.config.TLS.ServerName)
		})
	}
}

// TestConfigWithoutAddress proves that a dial function can do without an address.
func TestConfigWithoutAddress(t *testing.T) {
	t.Parallel()

	client, err := New(Config{Dial: new(net.Dialer).DialContext})
	require.NoError(t, err)
	assert.Empty(t, client.config.Address)
}

// TestConfigWithoutClientID proves that no kind of session needs a client identifier in the configuration.
func TestConfigWithoutClientID(t *testing.T) {
	t.Parallel()

	for _, version := range []Version{0, V5, V311} {
		for _, expiry := range []time.Duration{0, time.Hour} {
			client, err := New(Config{Address: "b", Version: version, SessionExpiry: expiry})
			require.NoError(t, err, "%v, %v", version, expiry)
			assert.Empty(t, client.config.ClientID)
		}
	}
}

// TestConfigRefused proves that a configuration that cannot work is refused before the client connects.
func TestConfigRefused(t *testing.T) {
	t.Parallel()

	message := Message{Topic: "t"}

	tests := []struct {
		name   string
		config Config
	}{
		{"no address", Config{}},
		{"URL", Config{Address: "mqtt://broker"}},
		{"unknown version", Config{Address: "b", Version: 3}},
		{"negative keep alive", Config{Address: "b", KeepAlive: -time.Second}},
		{"keep alive above the limit", Config{Address: "b", KeepAlive: maxKeepAlive + 1}},
		{"negative connect timeout", Config{Address: "b", ConnectTimeout: -1}},
		{"negative ping timeout", Config{Address: "b", PingTimeout: -1}},
		{
			"two sources of credentials",
			Config{Address: "b", Username: "u", Credentials: func(context.Context) (Credentials, error) {
				return Credentials{}, nil
			}},
		},
		{"authentication method without a name", Config{Address: "b", Authenticator: new(namelessAuthenticator)}},
		{"will with a wildcard", Config{Address: "b", Will: &Will{Topic: "#"}}},
		{"will at an unknown QoS", Config{Address: "b", Will: &Will{Topic: "t", QoS: 3}}},
		{"negative delay of the will", Config{Address: "b", Will: &Will{Message: message, Delay: -1}}},
		{"negative expiry of the will", Config{Address: "b", Will: &Will{Topic: "t", Expiry: -1}}},
		{
			"payload of the will that is not UTF-8",
			Config{Address: "b", Will: &Will{Topic: "t", Payload: []byte{0xFF}, UTF8: true}},
		},
		{"negative size of the queue", Config{Address: "b", MaximumQueueSize: -1}},
		{"client identifier that is not UTF-8", Config{Address: "b", ClientID: "\xff"}},
		{"negative session expiry", Config{Address: "b", SessionExpiry: -1}},
		{"store without a session that lasts", Config{Address: "b", Store: new(memory)}},
		{"unknown session that does not last", Config{Address: "b", AdoptSession: true}},
		{"clean start of an unknown session", Config{
			Address: "b", SessionExpiry: time.Second, CleanStart: true, AdoptSession: true,
		}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			client, err := New(test.config)
			require.ErrorIs(t, err, ErrConfig)
			assert.Nil(t, client)
		})
	}
}

// TestConfigNeedsV5 proves that an option that only 5.0 has cannot be used with 3.1.1 alone.
func TestConfigNeedsV5(t *testing.T) {
	t.Parallel()

	will := Message{Topic: "t"}

	tests := []struct {
		name   string
		config Config
	}{
		{"user properties", Config{UserProperties: []UserProperty{{Key: "k", Value: "v"}}}},
		{"response information", Config{RequestResponseInformation: true}},
		{"authenticator", Config{Authenticator: new(stubAuthenticator)}},
		{"password without a user name", Config{Password: []byte("p")}},
		{"delay of the will", Config{Will: &Will{Message: will, Delay: time.Second}}},
		{"property of the will", Config{Will: &Will{Topic: "t", UTF8: true}}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			test.config.Address = "broker"

			_, err := New(test.config)
			require.NoError(t, err)

			test.config.Version = V311

			_, err = New(test.config)
			require.ErrorIs(t, err, ErrConfig)
			require.ErrorIs(t, err, ErrUnsupported)
		})
	}
}
