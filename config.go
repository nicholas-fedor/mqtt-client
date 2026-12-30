// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"cmp"
	"context"
	"crypto/tls"
	"fmt"
	"math"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/nicholas-fedor/mqtt-client/internal/supervisor"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Config holds the settings of a [Client]. Only the address or a dial function is required.
type Config struct {
	// Credentials returns the user name and the password for each connection. It takes the place of
	// Username and Password. An error fails that attempt to connect.
	Credentials func(ctx context.Context) (Credentials, error)
	// Dial opens the connection in the place of a TCP dialer. It gets "tcp" and the address with its
	// port, and it has to return when the context ends. The connection must outlive the context. With
	// TLS set, the client runs TLS over the connection.
	//
	// Without a dial function the client connects directly. It does not read the proxy variables of the environment,
	// such as ALL_PROXY.
	//
	// The Close method of the connection has to end every read and write that waits, and must not wait long itself.
	//
	// [Client.Connect] tries again after an error of Dial, unless a certificate does not check out. An error with a
	// method Permanent() bool decides that itself. When it returns true, Connect returns the error at once. After the
	// first connection Retry decides instead, and [IsTemporary] respects the method.
	Dial func(ctx context.Context, network, address string) (net.Conn, error)
	// OnConnect is called after each connection. The hooks run one at a time, and a hook can call any
	// method of the client.
	OnConnect func(connection Connection)
	// OnDisconnect is called after each connection has ended. The reason is nil when the application
	// ended it.
	OnDisconnect func(reason error)
	// OnError is called with each error that no call returns, such as that of a message that nobody waits
	// for anymore. A failed attempt to connect is one of them when another attempt follows.
	OnError func(err error)
	// Retry decides after each failed attempt to connect, and after each lost connection, whether the client
	// tries again. It gets the number of failures in a row and the last one. It returns the wait before the next
	// attempt, or false to give up, and has to return at once. The default waits for up to a second, then twice
	// as long each time, and never longer than a minute. A connection that lasts a minute ends the row.
	// [NoRetry] never tries again. [IsTemporary] tells whether the failure can go away on its own.
	Retry func(failures int, err error) (time.Duration, bool)
	// Handler gets the messages of the broker. A [Router] picks a function by topic filter. A client that only
	// publishes needs none.
	Handler Handler
	// Authenticator carries out an enhanced authentication. Only 5.0 has it.
	Authenticator Authenticator
	// Store keeps the session when the program ends. It needs a SessionExpiry. The application closes the store
	// after the client has stopped.
	Store Store
	// TLS turns on TLS. An empty configuration checks the certificate of the broker against the
	// certificate authorities of the system.
	TLS *tls.Config
	// Will is the message that the broker publishes when the connection fails, or nil.
	Will *Will
	// Address is the host of the broker, with or without a port. The default port is 1883, or 8883 with
	// TLS. It can be empty when Dial knows where to connect to.
	Address string
	// ClientID identifies the client and its session. Without one it is that of the session in the Store. When there
	// is none, the client chooses it, or the broker does for a session that ends with the connection.
	ClientID string
	// Username is the user name, or empty for none.
	Username string
	// Password is the password, or nil for none. 3.1.1 allows one only with a user name.
	Password Secret
	// UserProperties holds user properties for the broker. Only 5.0 has them.
	UserProperties []UserProperty
	// KeepAlive is the longest time that the client is silent, in whole seconds. The broker can choose
	// another. The default is 60 seconds, and [NoKeepAlive] turns it off.
	KeepAlive time.Duration
	// ConnectTimeout bounds each attempt to connect. The default is 30 seconds.
	ConnectTimeout time.Duration
	// PingTimeout is how long the client waits for a broker that does not react before it gives up the
	// connection. The default is 10 seconds.
	PingTimeout time.Duration
	// SessionExpiry is how long the broker keeps the session after a connection. It is sent in whole seconds,
	// rounded up, and [Forever] sets no limit. The default is 0, and the session then ends with the connection.
	// A 3.1.1 broker keeps the session for as long as it wants to.
	SessionExpiry time.Duration
	// MaximumQueueSize limits the memory of the messages that wait to be sent, in bytes. While the queue is
	// full, a call that publishes waits for room. The same limit holds for the messages that wait for the
	// handler. Above it, those at QoS 0 are dropped. The default is 64 MiB.
	MaximumQueueSize int
	// MaximumPacketSize is the largest packet that the client accepts, in bytes. The default is no
	// limit. A larger packet ends the connection. On 3.1.1 the broker does not learn the limit.
	MaximumPacketSize uint32
	// ReceiveMaximum is how many messages at QoS 1 and 2 the broker can send without an acknowledgement. It
	// limits how many of them wait for the handler. The default is 256, and 3.1.1 has no such limit.
	ReceiveMaximum uint16
	// SendMaximum is how many messages at QoS 1 and 2 the client sends without an acknowledgement. In 5.0 the broker
	// can allow fewer, and the default is what it allows. A 3.1.1 broker does not tell its limit and can lose messages
	// above it, so the default is 20 there.
	SendMaximum uint16
	// InboundTopicAliases is how many topics the broker can replace by a number after their first message.
	// 3.1.1 has none. The default is 0.
	InboundTopicAliases uint16
	// OutboundTopicAliases is how many topics the client replaces by a number after their first message. The
	// broker can allow fewer, and 3.1.1 has none. The default is 0.
	OutboundTopicAliases uint16
	// Version is the only version to use. Without one the client tries 5.0 and then, when the broker
	// refuses that version, 3.1.1.
	Version Version
	// ManualAck leaves the acknowledgement of each message to the application, which calls [Delivery.Ack].
	// Otherwise the client acknowledges a message when the handler returns.
	ManualAck bool
	// CleanStart begins with a new session in the place of the one in the Store. Without a ClientID the client
	// identifier stays the same, so that the broker discards the old session too.
	CleanStart bool
	// AdoptSession goes on with a session at the broker that the client has no record of, such as that of an
	// earlier program without a Store. A message at QoS 2 can then arrive twice. Otherwise the broker has to
	// discard such a session.
	AdoptSession bool
	// RequestResponseInformation asks the broker for a [Connection.ResponseInformation]. Only 5.0 has
	// it.
	RequestResponseInformation bool
	// OmitProblemInformation asks the broker to leave out the reasons of its refusals. 3.1.1 has no
	// such reasons.
	OmitProblemInformation bool
}

// Credentials holds a user name and a password.
type Credentials struct {
	// Username is the user name, or empty for none.
	Username string
	// Password is the password, or nil for none.
	Password Secret
}

// NoKeepAlive is the [Config.KeepAlive] that turns the keep alive off. The client then does not notice
// when a connection dies in silence.
const NoKeepAlive time.Duration = -1

// Forever is the [Config.SessionExpiry] of a session that does not expire.
const Forever = math.MaxUint32 * time.Second

// The defaults of the configuration.
const (
	defaultKeepAlive      = 60 * time.Second
	defaultConnectTimeout = 30 * time.Second
	defaultPingTimeout    = 10 * time.Second
	defaultQueueSize      = 64 << 20
	defaultReceiveMaximum = 256
	defaultSendMaximum    = 20
)

// usualSize is the number of bytes in which most packets fit without a payload.
const usualSize = 1024

// maxKeepAlive is the longest keep alive that a CONNECT packet can hold.
const maxKeepAlive = math.MaxUint16 * time.Second

// buffers holds memory for the next checks, so that a check of a usual packet needs none of its own.
var buffers sync.Pool

// check checks a packet before there is a connection, so that a mistake does not wait for one.
//
// Parameters:
//   - outgoing: the packet.
//
// Returns:
//   - error: an error that says what is wrong, or nil. Another version can turn out to be in use later.
func (c *Config) check(outgoing packet.Packet) error {
	buffer, ok := buffers.Get().(*[usualSize]byte)
	if !ok {
		buffer = new([usualSize]byte)
	}

	defer buffers.Put(buffer)

	_, err := packet.Append(buffer[:0], c.versions()[0], outgoing)

	return err //nolint:wrapcheck // The error names the packet.
}

// checkOptions checks the options that do not go into the CONNECT packet as they are.
//
// Returns:
//   - error: an [ErrConfig] that says what is wrong, or nil.
func (c *Config) checkOptions() error {
	switch {
	case c.Credentials != nil && (c.Username != "" || c.Password != nil):
		return fmt.Errorf("%w: both Credentials and a user name or password", ErrConfig)
	case c.Authenticator != nil && c.Authenticator.Method() == "":
		return fmt.Errorf("%w: authentication method without a name", ErrConfig)
	case c.MaximumQueueSize < 0:
		return fmt.Errorf("%w: negative size of the queue", ErrConfig)
	default:
	}

	if c.Will == nil {
		return nil
	}

	err := c.Will.check()
	if err != nil {
		return fmt.Errorf("%w: will: %w", ErrConfig, err)
	}

	return nil
}

// checkSession checks the options for the session.
//
// Returns:
//   - error: an [ErrConfig] that says what is wrong, or nil.
func (c *Config) checkSession() error {
	switch {
	case c.SessionExpiry < 0:
		return fmt.Errorf("%w: negative session expiry", ErrConfig)
	case c.SessionExpiry == 0 && (c.Store != nil || c.AdoptSession):
		return fmt.Errorf("%w: Store or AdoptSession without SessionExpiry", ErrConfig)
	case c.CleanStart && c.AdoptSession:
		return fmt.Errorf("%w: both CleanStart and AdoptSession", ErrConfig)
	default:
		return nil
	}
}

// defaultPort returns the port of an address that has none.
//
// Returns:
//   - string: the port.
func (c *Config) defaultPort() string {
	if c.TLS == nil {
		return "1883"
	}

	return "8883"
}

// prepare fills in the defaults and checks the configuration.
//
// Returns:
//   - error: an [ErrConfig] that says what is wrong, or nil.
func (c *Config) prepare() error {
	err := c.prepareAddress()
	if err != nil {
		return err
	}

	err = c.prepareTimes()
	if err != nil {
		return err
	}

	err = c.checkSession()
	if err != nil {
		return err
	}

	err = c.checkOptions()
	if err != nil {
		return err
	}

	if c.Retry == nil {
		c.Retry = supervisor.Backoff
	}

	c.MaximumQueueSize = cmp.Or(c.MaximumQueueSize, defaultQueueSize)
	c.ReceiveMaximum = cmp.Or(c.ReceiveMaximum, defaultReceiveMaximum)

	credentials := Credentials{Username: c.Username, Password: c.Password}

	err = c.check(c.connect(
		supervisor.Request{ClientID: c.ClientID, Version: c.versions()[0], Discard: false}, credentials,
	))
	if err != nil {
		return fmt.Errorf("%w: %w", ErrConfig, err)
	}

	if c.Credentials == nil {
		// In a function, the password does not show when the client is printed.
		c.Credentials = func(context.Context) (Credentials, error) { return credentials, nil }
		c.Password = nil
	}

	return nil
}

// prepareAddress checks the address and adds the default port. It also gives TLS the name of the host.
//
// Returns:
//   - error: an [ErrConfig] that says what is wrong, or nil.
func (c *Config) prepareAddress() error {
	switch {
	case c.Address == "" && c.Dial != nil:
		return nil
	case c.Address == "":
		return fmt.Errorf("%w: no address", ErrConfig)
	case strings.Contains(c.Address, "://"):
		return fmt.Errorf("%w: address %q is a URL and not a host with a port", ErrConfig, c.Address)
	default:
	}

	host, port, err := net.SplitHostPort(c.Address)
	if err != nil {
		// Without a port, an IPv6 address can have brackets around it.
		host = strings.TrimSuffix(strings.TrimPrefix(c.Address, "["), "]")
	}

	c.Address = net.JoinHostPort(host, cmp.Or(port, c.defaultPort()))

	if c.TLS != nil && c.TLS.ServerName == "" {
		c.TLS = c.TLS.Clone()
		c.TLS.ServerName = host
	}

	return nil
}

// prepareTimes checks the times and fills in their defaults.
//
// Returns:
//   - error: an [ErrConfig] that says what is wrong, or nil.
func (c *Config) prepareTimes() error {
	c.KeepAlive = cmp.Or(c.KeepAlive, defaultKeepAlive)
	c.ConnectTimeout = cmp.Or(c.ConnectTimeout, defaultConnectTimeout)
	c.PingTimeout = cmp.Or(c.PingTimeout, defaultPingTimeout)

	if c.KeepAlive == NoKeepAlive {
		c.KeepAlive = 0
	}

	if c.KeepAlive < 0 || c.KeepAlive > maxKeepAlive {
		return fmt.Errorf("%w: keep alive of %s is not between 0 and %s", ErrConfig, c.KeepAlive, maxKeepAlive)
	}

	if c.ConnectTimeout < 0 || c.PingTimeout < 0 {
		return fmt.Errorf("%w: a timeout is negative", ErrConfig)
	}

	return nil
}

// sendMaximum returns how many unacknowledged messages the client sends when the broker allows any number.
//
// Parameters:
//   - version: the version of the connection.
//
// Returns:
//   - uint16: the number of messages.
func (c *Config) sendMaximum(version Version) uint16 {
	switch {
	case c.SendMaximum != 0:
		return c.SendMaximum
	case version == V311:
		return defaultSendMaximum
	default:
		return math.MaxUint16
	}
}

// NoRetry is the [Config.Retry] that never tries again. A lost connection then stops the client.
//
// Returns:
//   - [time.Duration]: 0.
//   - bool: false.
func NoRetry(int, error) (time.Duration, bool) {
	return 0, false
}
