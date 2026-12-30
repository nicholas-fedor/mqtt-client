// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"cmp"
	"context"
	"slices"

	"github.com/nicholas-fedor/mqtt-client/internal/inbox"
	"github.com/nicholas-fedor/mqtt-client/internal/link"
	"github.com/nicholas-fedor/mqtt-client/internal/order"
	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/internal/supervisor"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Client is an MQTT client. Its methods can be called from any goroutine.
type Client struct {
	// config is the configuration with its defaults.
	config *Config
	// hooks calls the functions of the application.
	hooks *order.Sequence[func()]
	// session holds what the client and the broker exchange.
	session *session.Session
	// supervisor opens the connections, runs them and ends them.
	supervisor *supervisor.Supervisor[Connection]
	// inbox passes the messages of the broker to the handler.
	inbox *inbox.Queue
}

// New returns a client that is not connected yet.
//
// Parameters:
//   - config: the configuration. The client keeps no reference to the memory of its will, its password
//     and its user properties.
//
// Returns:
//   - *Client: the client.
//   - error: an [ErrConfig] that says what is wrong, an error of the store, or nil.
func New(config Config) (*Client, error) { //nolint:gocritic // The client keeps a copy anyway.
	config.Password = slices.Clone(config.Password)
	config.UserProperties = slices.Clone(config.UserProperties)

	if config.Will != nil {
		config.Will = new(*config.Will)
		config.Will.detach()
	}

	err := config.prepare()
	if err != nil {
		return nil, err
	}

	client := &Client{
		config: &config, hooks: order.NewSequence(func(call func()) { call() }), session: nil, supervisor: nil,
		inbox: nil,
	}

	client.session = session.New(
		session.Hooks{Refusal: newReasonError, Report: client.report}, config.MaximumQueueSize, config.Store,
	)

	stored, err := config.load(client.session)
	if err != nil {
		return nil, err
	}

	client.supervisor = supervisor.New(supervisor.Config{
		Authenticator: config.Authenticator, Session: client.session, Dial: config.Dial, TLS: config.TLS,
		Prepare: config.introduce, Refusal: newReasonError, Inspect: inspectRefusal, Report: client.report,
		Retry: config.Retry, Address: config.Address, Versions: config.versions(), Timeout: config.ConnectTimeout,
		MaximumPacketSize: config.MaximumPacketSize, Lasting: config.SessionExpiry > 0,
		AdoptSession: config.AdoptSession,
	}, supervisor.Hooks[Connection]{
		Accept: client.accept, OnConnect: client.connected, OnDisconnect: client.disconnected,
	}, cmp.Or(config.ClientID, stored))

	var handle func(publish *packet.Publish, received *session.Delivery)

	if config.Handler != nil {
		handle = client.deliver
	}

	client.inbox = inbox.NewQueue(inbox.Config{
		Life: client.supervisor.Life(), Session: client.session, Handle: handle, Report: client.report,
		MaximumSize: config.MaximumQueueSize, ManualAck: config.ManualAck,
	})

	return client, nil
}

// Connect opens the first connection. From then on the client connects again on its own.
//
// After an error of the network, or when the broker is too busy, the call tries again until its context ends.
// [Config.Retry] can end that earlier. Another refusal by the broker ends the call at once. After an error
// nothing keeps running, and Connect can be called again.
//
// On a client that has lost its connection the call waits for the next one. While there is a connection it has
// no effect.
//
// Parameters:
//   - ctx: bounds the call. The connection outlives it. When it ends during an attempt, the call can take
//     another second to withdraw the will from the broker.
//
// Returns:
//   - error: a [*ReasonError] when the broker refuses the client, another error, or nil.
func (c *Client) Connect(ctx context.Context) error {
	return c.supervisor.Connect(ctx) //nolint:wrapcheck // The error says what failed.
}

// Connection describes the open connection.
//
// Returns:
//   - Connection: the description. It is empty when there is no connection.
//   - bool: true when there is a connection.
func (c *Client) Connection() (Connection, bool) {
	return c.supervisor.Connection()
}

// Done returns a channel that is closed when the client has stopped. A hook can still be running.
//
// Returns:
//   - <-chan struct{}: the channel.
func (c *Client) Done() <-chan struct{} {
	return c.supervisor.Stopped().Done()
}

// Err returns the reason why the client has stopped.
//
// Returns:
//   - error: an [ErrClosed] that wraps the reason. It is nil while the client runs and when the
//     application stopped it.
func (c *Client) Err() error {
	return c.supervisor.Err() //nolint:wrapcheck // It is the reason why the client has stopped.
}

// accept describes a connection that the broker has accepted, and returns what its transport has to know.
//
// Parameters:
//   - opened: the connection.
//
// Returns:
//   - Connection: the description.
//   - [link.Config]: what the transport has to know.
func (c *Client) accept(opened *supervisor.Admission) (Connection, link.Config) {
	info := newConnection(opened)

	return info, link.Config{
		Receive: c.inbox.Receive, Terms: info.terms(opened.Connect, c.config), KeepAlive: info.KeepAlive,
		PingTimeout: c.config.PingTimeout,
	}
}

// connected tells the application that a connection has begun.
//
// Parameters:
//   - info: the description of the connection.
func (c *Client) connected(info Connection) {
	if c.config.OnConnect != nil {
		c.hooks.Add(func() { c.config.OnConnect(info) })
	}
}

// disconnected tells the application that a connection has ended.
//
// Parameters:
//   - reason: why it ended, or nil when the application asked for it.
func (c *Client) disconnected(reason error) {
	if c.config.OnDisconnect != nil {
		c.hooks.Add(func() { c.config.OnDisconnect(reason) })
	}
}

// report passes an error that no call returns to the application.
//
// Parameters:
//   - failure: the error.
func (c *Client) report(failure error) {
	if c.config.OnError != nil {
		c.hooks.Add(func() { c.config.OnError(failure) })
	}
}
