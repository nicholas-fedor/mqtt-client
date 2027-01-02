// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"cmp"
	"context"
	"crypto/rand"
	"fmt"
	"time"

	"github.com/nicholas-fedor/mqtt-client/internal/supervisor"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// maxClientID is the number of characters in a client identifier that every 3.1.1 broker accepts.
const maxClientID = 23

// newClientID returns a random client identifier.
//
// Returns:
//   - string: the client identifier. It has only letters and digits.
func newClientID() string {
	return rand.Text()[:maxClientID]
}

// connect returns a CONNECT packet.
//
// An option that the version does not have goes into the packet all the same, so that writing the packet
// fails. The exceptions are the limits of the client, since they ask nothing of the broker that 3.1.1 lacks.
//
// Parameters:
//   - request: what the packet is for.
//   - credentials: the user name and the password.
//
// Returns:
//   - *packet.Connect: the packet. It has properties. Its client identifier is empty when the broker is to choose.
func (c *Config) connect(request supervisor.Request, credentials Credentials) *packet.Connect {
	// A connection that discards the session is like one of a client without a lasting session.
	expiry := c.SessionExpiry
	if request.Discard {
		expiry = 0
	}

	clientID := request.ClientID
	if clientID == "" && (request.Version == V311 || expiry > 0) {
		// 3.1.1 does not tell the client what the broker chose. A session that is to last needs a client identifier
		// that the client knows even when the answer of the broker gets lost. Nobody could end that session otherwise.
		clientID = newClientID()
	}

	// A new session that is to last does not begin with a clean start. In 3.1.1 such a session ends with the
	// connection, and in 5.0 a broker can lose it when it restarts.
	connect := &packet.Connect{
		Will: nil, Properties: c.properties(request.Version, expiry), ClientID: clientID, Username: nil,
		Password: credentials.Password, Version: request.Version, CleanStart: expiry == 0,
		KeepAlive: uint16(packet.Seconds(c.KeepAlive)), //nolint:gosec // It fits.
	}

	if c.Will != nil && !request.Discard {
		connect.Will = c.Will.packet()
	}

	if credentials.Username != "" {
		connect.Username = &credentials.Username
	}

	return connect
}

// introduce gets the credentials for an attempt to connect.
//
// Parameters:
//   - ctx: bounds the attempt.
//
// Returns:
//   - func(request supervisor.Request) *packet.Connect: makes the CONNECT packets of the attempt.
//   - error: the error of the function for the credentials, or nil.
func (c *Config) introduce(ctx context.Context) (func(request supervisor.Request) *packet.Connect, error) {
	credentials, err := c.Credentials(ctx)
	if err != nil {
		return nil, fmt.Errorf("credentials: %w", err)
	}

	return func(request supervisor.Request) *packet.Connect { return c.connect(request, credentials) }, nil
}

// properties returns the properties of a CONNECT packet.
//
// Parameters:
//   - version: the version of the connection.
//   - expiry: how long the session outlives the connection, or 0 when it does not.
//
// Returns:
//   - *packet.Properties: the properties.
func (c *Config) properties(version Version, expiry time.Duration) *packet.Properties {
	properties := new(packet.Properties)

	properties.UserProperties = c.UserProperties
	properties.RequestResponseInformation = c.RequestResponseInformation

	if c.Authenticator != nil {
		properties.AuthenticationMethod = c.Authenticator.Method()
	}

	if version == V5 {
		properties.MaximumPacketSize = c.MaximumPacketSize
		properties.ReceiveMaximum = c.ReceiveMaximum
		properties.TopicAliasMaximum = c.InboundTopicAliases

		if expiry > 0 {
			properties.SessionExpiryInterval = new(packet.Seconds(expiry))
		}

		if c.OmitProblemInformation {
			properties.RequestProblemInformation = new(false)
		}
	}

	return properties
}

// versions returns the versions that the client can use.
//
// Returns:
//   - []Version: the version of the configuration, or else all. The first one has every option that the client needs.
func (c *Config) versions() []Version {
	if c.Version != 0 {
		return []Version{c.Version}
	}

	return []Version{V5, V311}
}

// packet returns the will of a CONNECT packet.
//
// Returns:
//   - *packet.Will: the will.
func (w *Will) packet() *packet.Will {
	properties := w.properties()

	if w.Delay > 0 {
		properties = cmp.Or(properties, new(packet.Properties))
		properties.WillDelayInterval = packet.Seconds(w.Delay)
	}

	return &packet.Will{
		Properties: properties, Topic: w.Topic, Payload: w.Payload, QoS: w.QoS, Retain: w.Retain,
	}
}
