// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Client is an MQTT client. Its methods can be called from any goroutine.
type Client struct {
	// life ends when the client is closed. Its cause is an [ErrClosed], which also wraps the reason when
	// the client stopped on its own.
	life context.Context //nolint:containedctx // It stands for the client, not for a call.
	// finish ends life.
	finish context.CancelCauseFunc
	// stopped ends when the client has stopped, which is after the end of the connection. It has the cause of
	// life.
	stopped context.Context //nolint:containedctx // It stands for the client, not for a call.
	// settle ends stopped.
	settle context.CancelCauseFunc
	// config is the configuration with its defaults.
	config *Config
	// exchanger runs the enhanced authentications, or is nil.
	exchanger *exchanger
	// session holds what the client and the broker exchange.
	session *sharedSession
	// consumer passes the messages of the broker to the handler.
	consumer *consumer
	// transport is the open connection, or nil.
	transport *transport
	// connecting is the turn of the call of Connect that opens the connection. It guards clientID and
	// version.
	connecting turn
	// hooks calls the functions of the application.
	hooks *sequence[func()]
	// clientID is the client identifier, or empty while nobody has chosen one.
	clientID string
	// mu guards transport and busy, and the end of life.
	mu sync.Mutex
	// version is the version of the last connection, or 0.
	version Version
	// busy reports that there is a connection or an attempt to open one.
	busy bool
}

// New returns a client that is not connected yet.
//
// Parameters:
//   - config: the configuration. The client keeps no reference to the memory of its will, its password
//     and its user properties.
//
// Returns:
//   - *Client: the client.
//   - error: an [ErrConfig] that says what is wrong, or nil.
func New(config Config) (*Client, error) {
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

	life, finish := context.WithCancelCause(context.Background())
	stopped, settle := context.WithCancelCause(context.Background())
	client := &Client{
		life: life, finish: finish, stopped: stopped, settle: settle, config: &config, exchanger: nil, session: nil,
		consumer: nil, transport: nil, connecting: newTurn(), clientID: config.ClientID,
		hooks: newSequence(func(call func()) { call() }), mu: sync.Mutex{}, version: 0, busy: false,
	}

	client.session = newSharedSession(config.MaximumQueueSize, client.report)
	client.consumer = newConsumer(life, stopped, &config, client.session, client.report)

	if config.Authenticator != nil {
		client.exchanger = &exchanger{authenticator: config.Authenticator, turn: newTurn()}
	}

	return client, nil
}

// Connect opens the connection.
//
// After an error nothing keeps running, and Connect can be called again. On a client that is connected
// it has no effect.
//
// Parameters:
//   - ctx: bounds the call. The connection outlives it. When it ends during an attempt, the call can take
//     another second to withdraw the will from the broker.
//
// Returns:
//   - error: a [*ReasonError] when the broker refuses the client, another error, or nil.
func (c *Client) Connect(ctx context.Context) error {
	err := c.connecting.take(ctx)
	if err != nil {
		return fmt.Errorf("waiting for another call of Connect: %w", err)
	}
	defer c.connecting.pass()

	_, err = c.current()
	if err == nil {
		return nil
	}

	err = c.begin()
	if err != nil {
		return err
	}

	transport, err := c.establish(ctx)
	if err != nil {
		c.rest()

		return err
	}

	return c.start(transport)
}

// Connection describes the open connection.
//
// Returns:
//   - Connection: the description. It is empty when there is no connection.
//   - bool: true when there is a connection.
func (c *Client) Connection() (Connection, bool) {
	transport, err := c.current()
	if err != nil {
		return Connection{}, false //nolint:exhaustruct // There is nothing to describe.
	}

	return transport.info, true
}

// Disconnect ends the connection and stops the client for good. The broker does not publish the will.
//
// Parameters:
//   - ctx: when it ends, the connection is closed without another word.
//
// Returns:
//   - error: the reason why the broker did not get the DISCONNECT packet, or nil. It is also nil when
//     there is no connection.
func (c *Client) Disconnect(ctx context.Context) error {
	return c.end(ctx, packet.NormalDisconnection)
}

// DisconnectWithWill is [Client.Disconnect], except that the broker publishes the will of the open
// connection.
//
// Parameters:
//   - ctx: when it ends, the connection is closed without another word.
//
// Returns:
//   - error: the reason why the broker did not get the DISCONNECT packet, or nil. 3.1.1 has no packet for
//     this, so the client closes the connection, which has the same effect.
func (c *Client) DisconnectWithWill(ctx context.Context) error {
	return c.end(ctx, packet.DisconnectWithWill)
}

// Done returns a channel that is closed when the client has stopped. A hook can still be running.
//
// Returns:
//   - <-chan struct{}: the channel.
func (c *Client) Done() <-chan struct{} {
	return c.stopped.Done()
}

// Err returns the reason why the client has stopped.
//
// Returns:
//   - error: an [ErrClosed] that wraps the reason. It is nil while the client runs and when the
//     application stopped it.
func (c *Client) Err() error {
	reason := context.Cause(c.life)
	if isPlainClose(reason) {
		return nil
	}

	return reason
}

// awaitRest waits until neither a connection nor an attempt to open one is left.
//
// Parameters:
//   - ctx: bounds the wait.
//
// Returns:
//   - error: the cause of the end of the context, or nil.
func (c *Client) awaitRest(ctx context.Context) error {
	select {
	case <-c.stopped.Done():
	case <-ctx.Done():
	}

	// The context can be that of a handler, which ends together with the client.
	select {
	case <-c.stopped.Done():
		return nil
	default:
		return fmt.Errorf("waiting for the end of the connection: %w", context.Cause(ctx))
	}
}

// begin notes the start of an attempt to connect.
//
// Returns:
//   - error: an [ErrClosed] when the client is closed or about to stop, or nil. The client is then busy
//     until it rests.
func (c *Client) begin() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.life.Err() != nil {
		return context.Cause(c.life)
	}

	if c.transport != nil {
		// The connection has ended, and the client stops as soon as it is closed.
		return fmt.Errorf("%w: %w", ErrClosed, context.Cause(c.transport.life))
	}

	c.busy = true

	return nil
}

// current returns the open connection.
//
// Returns:
//   - *transport: the connection.
//   - error: an [ErrClosed] or [ErrConnectionLost] when there is none, or nil.
func (c *Client) current() (*transport, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch {
	case c.life.Err() != nil:
		return nil, context.Cause(c.life)
	case c.transport == nil:
		return nil, ErrConnectionLost
	case c.transport.life.Err() != nil:
		return nil, context.Cause(c.transport.life)
	default:
		return c.transport, nil
	}
}

// end stops the client and waits until it has stopped.
//
// Parameters:
//   - ctx: when it ends, the connection is closed at once.
//   - code: the reason code for the broker.
//
// Returns:
//   - error: the reason why the broker did not get the DISCONNECT packet, or nil.
func (c *Client) end(ctx context.Context, code ReasonCode) error {
	transport := c.stop(ErrClosed)
	if transport == nil {
		return c.awaitRest(ctx)
	}

	transport.leave(code)

	err := c.awaitRest(ctx)
	if err != nil {
		_ = transport.stream.conn.Close()

		<-c.stopped.Done()
	}

	failure := transport.outcome()
	if err != nil && failure != nil {
		return fmt.Errorf("%w: %w", err, failure)
	}

	return failure
}

// report passes an error that no call returns to the application.
//
// Parameters:
//   - failure: the error.
func (c *Client) report(failure error) {
	if c.config.OnError != nil {
		c.hooks.add(func() { c.config.OnError(failure) })
	}
}

// rest notes the end of a connection or of an attempt to open one.
func (c *Client) rest() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.busy = false
	c.transport = nil

	if c.life.Err() != nil {
		c.settle(context.Cause(c.life))
	}
}

// run runs the connection to its end and then stops the client.
//
// Parameters:
//   - transport: the connection.
func (c *Client) run(transport *transport) {
	reason := transport.run()

	if isPlainClose(reason) {
		reason = nil
	} else {
		c.stop(fmt.Errorf("%w: %w", ErrClosed, reason))
	}

	if c.config.OnDisconnect != nil {
		c.hooks.add(func() { c.config.OnDisconnect(reason) })
	}

	c.rest()
}

// start puts a connection to use.
//
// Parameters:
//   - transport: the connection.
//
// Returns:
//   - error: an [ErrClosed] when the client was closed in the meantime, or nil.
func (c *Client) start(transport *transport) error {
	c.version = transport.info.Version
	c.clientID = transport.info.ClientID

	c.mu.Lock()
	defer c.mu.Unlock()

	c.transport = transport

	if c.config.OnConnect != nil {
		info := transport.info

		c.hooks.add(func() { c.config.OnConnect(info) })
	}

	go c.run(transport)

	if c.life.Err() != nil {
		transport.leave(packet.NormalDisconnection)

		return context.Cause(c.life)
	}

	return nil
}

// stop closes the client, which ends every call that waits. Only the first call has an effect.
//
// Parameters:
//   - reason: an [ErrClosed], which wraps the reason if there is one.
//
// Returns:
//   - *transport: the connection to end, or nil.
func (c *Client) stop(reason error) *transport {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.life.Err() == nil {
		c.finish(reason)
		c.session.close(reason)

		if !c.busy {
			c.settle(reason)
		}
	}

	return c.transport
}
