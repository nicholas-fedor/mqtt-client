// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"

	"github.com/nicholas-fedor/mqtt-client/internal/inbox"
	"github.com/nicholas-fedor/mqtt-client/internal/link"
	"github.com/nicholas-fedor/mqtt-client/internal/order"
	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/internal/supervisor"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Client is an MQTT client. Its methods can be called from any goroutine.
type Client struct {
	// life ends when the client is closed. Its cause is an [ErrClosed], which also wraps the reason when
	// the client stopped on its own.
	life context.Context //nolint:containedctx // It stands for the client, not for a call.
	// finish ends life.
	finish context.CancelCauseFunc
	// stopped ends when the client is closed, nobody is busy with it and no call of EndSession is under way. It has
	// the cause of life.
	stopped context.Context //nolint:containedctx // It stands for the client, not for a call.
	// settle ends stopped.
	settle context.CancelCauseFunc
	// config is the configuration with its defaults.
	config *Config
	// opener opens the connections.
	opener *supervisor.Opener
	// session holds what the client and the broker exchange.
	session *session.Session
	// inbox passes the messages of the broker to the handler.
	inbox *inbox.Queue
	// line is the connection in use, or nil.
	line *line
	// changed tells the calls that wait that a connection has begun or ended, or that nobody is busy.
	changed *sync.Cond
	// hooks calls the functions of the application.
	hooks *order.Sequence[func()]
	// ending counts the calls of EndSession that are under way.
	ending int
	// mu guards line, ending and busy, and the end of life and stopped.
	mu sync.Mutex
	// busy reports that someone works on a connection. That is a call of Connect at first, then the goroutine that
	// runs the connections, and in the end a call of EndSession.
	busy bool
}

// line is a connection in use.
type line struct {
	// transport runs the connection.
	transport *link.Transport
	// info describes the connection.
	info Connection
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

	life, finish := context.WithCancelCause(context.Background())
	stopped, settle := context.WithCancelCause(context.Background())
	client := &Client{
		life: life, finish: finish, stopped: stopped, settle: settle, config: &config, opener: nil, session: nil,
		inbox: nil, line: nil, changed: nil, hooks: order.NewSequence(func(call func()) { call() }), ending: 0,
		mu: sync.Mutex{}, busy: false,
	}

	client.changed = sync.NewCond(&client.mu)
	client.session = session.New(
		session.Hooks{Refusal: newReasonError, Report: client.report}, config.MaximumQueueSize, config.Store,
	)

	var handle func(publish *packet.Publish, received *session.Delivery)

	if config.Handler != nil {
		handle = client.deliver
	}

	client.inbox = inbox.NewQueue(inbox.Config{
		Life: life, Session: client.session, Handle: handle, Report: client.report,
		MaximumSize: config.MaximumQueueSize, ManualAck: config.ManualAck,
	})

	stored, err := config.load(client.session)
	if err != nil {
		return nil, err
	}

	client.opener = supervisor.NewOpener(supervisor.Config{
		Authenticator: config.Authenticator, Session: client.session, Dial: config.Dial, TLS: config.TLS,
		Prepare: config.introduce, Refusal: newReasonError, Inspect: inspectRefusal, Report: client.report,
		Retry: config.Retry, Address: config.Address, Versions: config.versions(), Timeout: config.ConnectTimeout,
		MaximumPacketSize: config.MaximumPacketSize, Lasting: config.SessionExpiry > 0,
		AdoptSession: config.AdoptSession,
	}, cmp.Or(config.ClientID, stored))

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
	_, err := c.current()
	if err == nil {
		// A program can call Connect before each message, so this must not set up a wait.
		return nil
	}

	ctx, release := link.Within(ctx, c.life)
	defer release()

	first, err := c.claim(ctx)
	if err != nil || !first {
		return err
	}

	opened, err := c.opener.Reach(ctx)
	if err != nil {
		c.rest()

		return err //nolint:wrapcheck // The error says what failed.
	}

	go c.run(c.use(opened))

	return context.Cause(c.life) //nolint:contextcheck // It has a cause when the client was closed meanwhile.
}

// Connection describes the open connection.
//
// Returns:
//   - Connection: the description. It is empty when there is no connection.
//   - bool: true when there is a connection.
func (c *Client) Connection() (Connection, bool) {
	line, err := c.current()
	if err != nil {
		return Connection{}, false
	}

	return line.info, true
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
	if link.IsPlainClose(reason) {
		return nil
	}

	return reason
}

// await waits until a try succeeds.
//
// Parameters:
//   - ctx: bounds the wait.
//   - try: reports success. It runs with mu held, at first and then after each change.
//
// Returns:
//   - error: the cause of the end of the context, or nil.
func (c *Client) await(ctx context.Context, try func() bool) error {
	stop := context.AfterFunc(ctx, func() {
		c.mu.Lock()
		defer c.mu.Unlock()

		c.changed.Broadcast()
	})
	defer stop()

	c.mu.Lock()
	defer c.mu.Unlock()

	for !try() {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}

		c.changed.Wait()
	}

	return nil
}

// claim waits until there is a connection, or until the caller has to open the first one.
//
// Parameters:
//   - ctx: bounds the wait. It also ends with the client.
//
// Returns:
//   - bool: true when the caller has to open it. The caller is then busy with the client until it rests.
//   - error: an [ErrClosed], the cause of the end of the context with the reason why there is no connection, or nil.
func (c *Client) claim(ctx context.Context) (bool, error) {
	var first bool

	err := c.await(ctx, func() bool {
		if c.life.Err() != nil {
			return true
		}

		first = c.occupy()

		return first || c.isOpen()
	})

	switch {
	case first:
		return true, nil
	case c.life.Err() != nil:
		return false, context.Cause(c.life) //nolint:contextcheck // It has the reason why the client has stopped.
	case err != nil:
		return false, fmt.Errorf("waiting for a connection: %w", c.session.Lapse(ctx))
	default:
		return false, nil
	}
}

// conclude notes that the client has stopped, once it has. The caller holds mu.
func (c *Client) conclude() {
	if c.life.Err() != nil && !c.busy && c.ending == 0 {
		c.settle(context.Cause(c.life))
	}
}

// current returns the open connection.
//
// Returns:
//   - *line: the connection.
//   - error: an [ErrClosed] or [ErrConnectionLost] when there is none, or nil.
func (c *Client) current() (*line, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch {
	case c.life.Err() != nil:
		return nil, context.Cause(c.life)
	case c.isOpen():
		return c.line, nil
	case c.line == nil:
		return nil, ErrConnectionLost
	default:
		return nil, c.line.transport.Reason() //nolint:wrapcheck // It is the reason for the end.
	}
}

// isOpen reports whether there is an open connection. The caller holds mu.
//
// Returns:
//   - bool: true when there is one. It is false once the connection has begun to end.
func (c *Client) isOpen() bool {
	return c.line != nil && c.line.transport.IsOpen()
}

// lose notes the end of a connection.
//
// Parameters:
//   - reason: why it ended.
func (c *Client) lose(reason error) {
	if link.IsPlainClose(reason) {
		reason = nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	c.line = nil

	c.changed.Broadcast()

	if c.config.OnDisconnect != nil {
		c.hooks.Add(func() { c.config.OnDisconnect(reason) })
	}
}

// occupy makes the caller busy with the client, unless someone is already. The caller holds mu.
//
// Returns:
//   - bool: true when it does. The caller then has to rest in the end.
func (c *Client) occupy() bool {
	if c.busy {
		return false
	}

	c.busy = true

	return true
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

// rest notes that the one that was busy with the client is done.
func (c *Client) rest() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.busy = false

	c.changed.Broadcast()
	c.conclude()
}

// use puts a connection to use. When the client was closed in the meantime, the connection ends in good order.
//
// Parameters:
//   - opened: the connection, which the broker has accepted.
//
// Returns:
//   - *line: the connection. The caller has to run its transport.
func (c *Client) use(opened *supervisor.Admission) *line {
	info := newConnection(opened)
	transport := link.NewTransport(opened.Handshake, link.Config{
		Session: c.session, Receive: c.inbox.Receive, Terms: info.terms(opened.Connect, c.config),
		KeepAlive: info.KeepAlive, PingTimeout: c.config.PingTimeout,
	})
	line := &line{transport: transport, info: info}

	c.mu.Lock()
	defer c.mu.Unlock()

	c.line = line

	c.changed.Broadcast()

	if c.config.OnConnect != nil {
		c.hooks.Add(func() { c.config.OnConnect(line.info) })
	}

	if c.life.Err() != nil {
		transport.Leave(packet.NormalDisconnection, nil)
	}

	return line
}
