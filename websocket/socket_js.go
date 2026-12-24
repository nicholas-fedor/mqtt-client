// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package websocket

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"sync/atomic"
	"syscall/js"
	"time"
)

// socket is a WebSocket object of the browser, which sends and receives in the background.
type socket struct {
	// life ends when no more messages arrive. Its cause is the reason, which is [net.ErrClosed] when the
	// application closed the connection.
	life context.Context //nolint:containedctx // It stands for the connection, not for a call.
	// end ends life. Only the first reason counts.
	end context.CancelCauseFunc
	// object is the JavaScript object.
	object js.Value
	// opened is closed when the server has agreed to the connection.
	opened chan struct{}
	// arrived holds the bytes that have arrived and are not in the pipe yet.
	arrived chan []byte
	// listeners holds the functions that the browser calls until the end of the connection.
	listeners []js.Func
}

// The status codes of WebSocket for a connection that ends without an error of the client.
const (
	statusNormal    = 1000
	statusGoingAway = 1001
	statusNone      = 1005
	statusLost      = 1006
)

const (
	// maxBacklog is how many bytes wait in the browser on a fast connection before a write waits too. A slow one begins
	// to wait at 16 KiB, because a ping has to get past them before the broker seems to be gone.
	maxBacklog = 256 << 10
	// backlogTime is the time between two looks at the bytes that wait. The browser has no event for them, and it makes
	// the time longer for a page in the background.
	backlogTime = 10 * time.Millisecond
	// maxUnread is how many bytes of several messages wait for the pipe. Those that it is handing over do not count.
	maxUnread = 16 << 20
)

// The errors of a browser.
var (
	// errBrowser reports a setting that a browser keeps to itself.
	errBrowser = fmt.Errorf("%w in a browser", errors.ErrUnsupported)
	// errUnopened reports a connection that does not come about. The browser hides the reason from programs.
	errUnopened = errors.New("browser could not open the connection, and only its console says why")
	// errRefused reports a server that ends the connection because of an error.
	errRefused = errors.New("server closed the connection")
	// errText reports a server that sends text, which MQTT does not allow.
	errText = errors.New("server sent a text message")
	// errUnread reports a client that does not keep up with the server.
	errUnread = errors.New("more than 16 MiB from the server were left unread")
)

// checkOptions refuses the settings that a browser does not take from a program.
//
// Parameters:
//   - options: the settings.
//
// Returns:
//   - error: an error that names the setting, or nil.
func checkOptions(options Options) error {
	switch {
	case len(options.Header) > 0:
		return fmt.Errorf("%w: HTTP header fields", errBrowser)
	case options.HTTPClient != nil:
		return fmt.Errorf("%w: another HTTP client", errBrowser)
	default:
		return nil
	}
}

// newSocket starts a connection.
//
// Parameters:
//   - address: the URL of the broker.
//
// Returns:
//   - *socket: the connection that the browser is about to open.
//   - error: the reason why the browser does not try, or nil. It does not hold the URL, which can have a token.
func newSocket(address string) (started *socket, err error) { //nolint:nonamedreturns // The panic becomes an error.
	constructor := js.Global().Get("WebSocket")
	if constructor.Type() != js.TypeFunction {
		return nil, fmt.Errorf("%w: JavaScript without WebSocket", errors.ErrUnsupported)
	}

	defer func() {
		if thrown, ok := recover().(js.Error); ok {
			err = fmt.Errorf("%w: the browser throws a %s", ErrURL, thrown.Get("name"))
		}
	}()

	life, end := context.WithCancelCause(context.Background())

	started = &socket{
		life: life, end: end, object: constructor.New(address, []any{subprotocol}), opened: make(chan struct{}),
		arrived: make(chan []byte, 1), listeners: nil,
	}

	started.object.Set("binaryType", "arraybuffer")
	started.listen("open", func(js.Value) { close(started.opened) })
	started.listen("message", started.receive)
	started.listen("close", started.finish)

	return started, nil
}

// open connects to a broker.
//
// Parameters:
//   - ctx: bounds the attempt. The connection outlives it.
//   - address: the URL of the broker.
//
// Returns:
//   - [net.Conn]: the connection.
//   - error: the reason why there is none, or nil. It does not hold the URL, which can have a token.
func open(ctx context.Context, address string, _ Options) (net.Conn, error) {
	socket, err := newSocket(address)
	if err != nil {
		return nil, &permanentError{err: err}
	}

	select {
	case <-socket.opened:
	case <-socket.life.Done():
		return nil, errUnopened
	case <-ctx.Done():
		socket.close()

		return nil, context.Cause(ctx)
	}

	if socket.object.Get("protocol").String() == "" {
		socket.close()

		return nil, &permanentError{err: ErrSubprotocol}
	}

	reads, received := net.Pipe()
	writes, written := net.Pipe()

	go socket.fill(received)
	go socket.drain(written)

	return &conn{Conn: reads, writes: writes, socket: socket, closed: atomic.Bool{}}, nil
}

// close closes the connection.
//
// The browser still sends what it has taken.
func (s *socket) close() {
	s.object.Call("close", statusNormal)
}

// drain sends what the client writes to the pipe, until the connection has ended.
//
// Parameters:
//   - pipe: the end of the pipe.
func (s *socket) drain(pipe net.Conn) {
	defer s.close()

	// A write must not wait for a connection that has ended.
	context.AfterFunc(s.life, func() { _ = pipe.Close() })

	var buffer [messageSize]byte

	// The browser copies a message when it takes it. An array for each one would stay in memory until the next
	// garbage collection of Go, which knows nothing of its size.
	message := js.Global().Get("Uint8Array").New(messageSize)
	limit := messageSize

	for s.life.Err() == nil {
		count, err := pipe.Read(buffer[:])
		if err != nil {
			return
		}

		// The write can have returned, and the client can have closed the connection right after it. These bytes still
		// have to go out.
		js.CopyBytesToJS(message, buffer[:count])
		s.object.Call("send", message.Call("subarray", 0, count))

		for s.object.Get("bufferedAmount").Int() > limit {
			select {
			case <-time.After(backlogTime):
			case <-s.life.Done():
				return
			}

			if s.object.Get("bufferedAmount").Int() == 0 {
				// The connection carries more than that between two looks.
				limit = min(limit+limit, maxBacklog)
			}
		}
	}
}

// fill writes to the pipe what the browser receives, and closes it after the last byte.
//
// Parameters:
//   - pipe: the end of the pipe.
func (s *socket) fill(pipe net.Conn) {
	defer pipe.Close()

	for s.life.Err() == nil || len(s.arrived) > 0 {
		select {
		case received := <-s.arrived:
			_, err := pipe.Write(received)
			if err != nil {
				return
			}
		case <-s.life.Done():
		}
	}
}

// finish notes the end of the connection.
//
// The browser calls nothing after it.
//
// Parameters:
//   - event: the CloseEvent.
func (s *socket) finish(event js.Value) {
	switch code := event.Get("code").Int(); code {
	case statusNormal, statusGoingAway, statusNone, statusLost:
		s.end(io.EOF)
	default:
		s.end(fmt.Errorf("%w with status %d and reason %q", errRefused, code, event.Get("reason")))
	}

	for _, listener := range s.listeners {
		listener.Release()
	}
}

// listen has the browser call a function for each event of a kind.
//
// Parameters:
//   - kind: the name of the event.
//   - call: the function. It must not wait, because the browser waits for it.
func (s *socket) listen(kind string, call func(event js.Value)) {
	listener := js.FuncOf(func(_ js.Value, arguments []js.Value) any {
		call(arguments[0])

		return nil
	})

	s.listeners = append(s.listeners, listener)
	s.object.Call("addEventListener", kind, listener)
}

// receive takes a message.
//
// Text ends the connection, and so does a client that leaves too many messages unread. The browser cannot hold back the
// server.
//
// Parameters:
//   - event: the MessageEvent.
func (s *socket) receive(event js.Value) {
	data := event.Get("data")

	switch {
	case s.life.Err() != nil:
		return
	case data.Type() == js.TypeString:
		s.end(errText)

		return
	case data.Get("byteLength").Int() == 0:
		// The client would get a read without a byte.
		return
	default:
	}

	var waiting []byte

	select {
	case waiting = <-s.arrived:
	default:
	}

	message := js.Global().Get("Uint8Array").New(data)
	size, total := len(waiting), len(waiting)+message.Length()

	// Nothing else sends to the channel, and it is empty now.
	if size > 0 && total > maxUnread {
		s.arrived <- waiting

		s.end(errUnread)

		return
	}

	waiting = slices.Grow(waiting, message.Length())[:total]
	js.CopyBytesToGo(waiting[size:], message)

	s.arrived <- waiting
}
