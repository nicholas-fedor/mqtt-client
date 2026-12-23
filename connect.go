// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"cmp"
	"crypto/rand"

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
//   - version: the version of the connection.
//   - clientID: the client identifier, or an empty one when nobody has chosen it yet.
//   - credentials: the user name and the password.
//
// Returns:
//   - *packet.Connect: the packet. It has properties. Its client identifier is empty when the broker is to choose.
func (c *Config) connect(version Version, clientID string, credentials Credentials) *packet.Connect {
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

		if c.SessionExpiry > 0 {
			properties.SessionExpiryInterval = new(packet.Seconds(c.SessionExpiry))
		}

		if c.OmitProblemInformation {
			properties.RequestProblemInformation = new(false)
		}
	}

	// A new session that is to last does not begin with a clean start. In 3.1.1 such a session ends with the
	// connection, and in 5.0 a broker can lose it when it restarts.
	clean := c.SessionExpiry == 0

	if clientID == "" && (version == V311 || !clean) {
		// 3.1.1 does not tell the client what the broker chose. A session that is to last needs a client identifier
		// that the client knows even when the answer of the broker gets lost. Nobody could end that session otherwise.
		clientID = newClientID()
	}

	connect := &packet.Connect{
		Will: nil, Properties: properties, ClientID: clientID, Username: nil, Password: credentials.Password,
		KeepAlive: uint16(packet.Seconds(c.KeepAlive)), Version: version, CleanStart: clean, //nolint:gosec // It fits.
	}

	if c.Will != nil {
		connect.Will = c.Will.packet()
	}

	if credentials.Username != "" {
		connect.Username = &credentials.Username
	}

	return connect
}

// versions returns the versions to try in order.
//
// Parameters:
//   - last: the version of the last connection, or 0 when there was none.
//
// Returns:
//   - []Version: the versions. There is at least one.
func (c *Config) versions(last Version) []Version {
	switch {
	case c.Version != 0:
		return []Version{c.Version}
	case last == V311:
		return []Version{V311, V5}
	default:
		return []Version{V5, V311}
	}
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
