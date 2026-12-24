// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package websocket

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"syscall/js"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// remote is the WebSocket object that the browser made last, seen from the server.
type remote struct {
	object js.Value
}

// class is a WebSocket for the tests that does nothing on its own. Like that of a browser, it refuses some status codes
// and quotes the URL in its errors. The test gets it only when the client waits, since a browser sends no event before.
const class = `return class extends EventTarget {
	constructor(url, protocols) {
		super();
		if (url.includes("refused")) throw new DOMException("The URL '" + url + "' is invalid.", "SyntaxError");
		Object.assign(this, { url, protocols, protocol: "mqtt", bufferedAmount: 0, sent: [], closed: [] });
		queueMicrotask(() => made(this));
	}
	send(message) { this.sent.push(message.slice()); }
	close(code) {
		if (code !== 1000 && !(code >= 3000 && code < 5000)) throw new DOMException("invalid code", "InvalidAccessError");
		this.closed.push(code);
	}
}`

// browser puts the WebSocket for the tests in the place of the real one, and returns the objects that the client makes.
//
// The tests do not run in parallel, because they share it.
func browser(t *testing.T) <-chan *remote {
	t.Helper()

	objects := make(chan *remote, 1)
	made := js.FuncOf(func(_ js.Value, arguments []js.Value) any {
		objects <- &remote{object: arguments[0]}

		return nil
	})

	replace(t, js.Global().Get("Function").New("made", class).Invoke(made))
	t.Cleanup(made.Release)

	return objects
}

// replace puts another value in the place of the WebSocket constructor until the end of the test.
func replace(t *testing.T, value any) {
	t.Helper()

	original := js.Global().Get("WebSocket")
	js.Global().Set("WebSocket", value)
	t.Cleanup(func() { js.Global().Set("WebSocket", original) })
}

// dial connects to a server that agrees, and returns both ends.
func dial(t *testing.T) (*remote, net.Conn) {
	t.Helper()

	objects := browser(t)
	conns := make(chan net.Conn, 1)

	go func() {
		conn, err := Dialer("ws://example.com", Options{})(t.Context(), "", "")
		assert.NoError(t, err)
		conns <- conn
	}()

	server := <-objects
	server.emit("open", nil)

	conn := <-conns
	t.Cleanup(func() { _ = conn.Close() })

	return server, conn
}

// attempt connects to a URL on its own, and returns the error.
func attempt(ctx context.Context, address string) <-chan error {
	return start(func() error {
		_, err := Dialer(address, Options{})(ctx, "", "")

		return err
	})
}

// closed returns the status codes with which the client closed the connection.
//
// The call waits for the first one.
func (r *remote) closed(t *testing.T) []int {
	t.Helper()
	require.Eventually(t, func() bool { return r.object.Get("closed").Length() > 0 }, time.Second, time.Millisecond)

	count := r.object.Get("closed").Length()
	codes := make([]int, 0, count)

	for index := range count {
		codes = append(codes, r.object.Get("closed").Index(index).Int())
	}

	return codes
}

// emit sends an event with the given fields to the client.
func (r *remote) emit(kind string, fields map[string]any) {
	event := js.Global().Get("Event").New(kind)
	js.Global().Get("Object").Call("assign", event, fields)
	r.object.Call("dispatchEvent", event)
}

// end closes the connection from the side of the server.
func (r *remote) end(code int, reason string) {
	r.emit("close", map[string]any{"code": code, "reason": reason})
}

// send sends a binary message to the client.
func (r *remote) send(message string) {
	content := js.Global().Get("Uint8Array").New(len(message))
	js.CopyBytesToJS(content, []byte(message))
	r.emit("message", map[string]any{"data": content.Get("buffer")})
}

// sent returns the messages of the client.
func (r *remote) sent() []string {
	count := r.object.Get("sent").Length()
	messages := make([]string, 0, count)

	for index := range count {
		message := make([]byte, r.object.Get("sent").Index(index).Length())
		js.CopyBytesToGo(message, r.object.Get("sent").Index(index))
		messages = append(messages, string(message))
	}

	return messages
}

// TestOpen proves that the client asks for MQTT [MQTT-6.0.0-3] and wants binary messages as bytes.
func TestOpen(t *testing.T) {
	server, conn := dial(t)

	assert.Equal(t, "ws://example.com", server.object.Get("url").String())
	assert.Equal(t, 1, server.object.Get("protocols").Length())
	assert.Equal(t, "mqtt", server.object.Get("protocols").Index(0).String())
	assert.Equal(t, "arraybuffer", server.object.Get("binaryType").String())
	assert.Zero(t, server.object.Get("closed").Length())
	require.NoError(t, conn.Close())
}

// TestOpenGivesUp proves that an attempt ends with its context, and that no connection stays behind.
func TestOpenGivesUp(t *testing.T) {
	objects := browser(t)
	ctx, cancel := context.WithCancelCause(t.Context())
	result := attempt(ctx, "ws://example.com")
	server := <-objects

	cancel(errStub)
	require.ErrorIs(t, <-result, errStub)
	assert.Equal(t, []int{1000}, server.closed(t))
}

// TestOpenFails proves that a server that cannot be reached is worth another attempt, and that the error does not show a
// token in the URL.
func TestOpenFails(t *testing.T) {
	objects := browser(t)
	result := attempt(t.Context(), "ws://user:hidden@example.com/?token=hidden")
	(<-objects).end(1006, "")

	err := <-result
	require.ErrorIs(t, err, errUnopened)
	assert.False(t, isPermanent(err))
	assert.NotContains(t, err.Error(), "hidden")
}

// TestOpenWithoutMQTT proves that the client leaves a server that does not agree to MQTT.
func TestOpenWithoutMQTT(t *testing.T) {
	objects := browser(t)
	result := attempt(t.Context(), "ws://example.com")
	server := <-objects

	server.object.Set("protocol", "")
	server.emit("open", nil)

	err := <-result
	require.ErrorIs(t, err, ErrSubprotocol)
	assert.True(t, isPermanent(err))
	assert.Equal(t, []int{1000}, server.closed(t))
}

// TestOpenWithoutWebSocket proves that JavaScript without WebSocket is a permanent error.
func TestOpenWithoutWebSocket(t *testing.T) {
	replace(t, js.Undefined())

	err := <-attempt(t.Context(), "ws://example.com")
	require.ErrorIs(t, err, errors.ErrUnsupported)
	require.EqualError(t, err, "unsupported operation: JavaScript without WebSocket")
	assert.True(t, isPermanent(err))
}

// TestOpenRefused proves that what a browser cannot do is a permanent error.
//
// A setting that the browser does not take is one of them, because the application would miss a token.
func TestOpenRefused(t *testing.T) {
	browser(t)

	for name, test := range map[string]struct {
		want    error
		address string
		options Options
		text    string
	}{
		"header": {
			errors.ErrUnsupported, "ws://example.com",
			Options{Header: http.Header{"Authorization": {"hidden"}}},
			"unsupported operation in a browser: HTTP header fields",
		},
		"HTTP client": {
			errors.ErrUnsupported, "ws://example.com",
			Options{HTTPClient: http.DefaultClient},
			"unsupported operation in a browser: another HTTP client",
		},
		"URL": {
			ErrURL, "ws://refused/?token=hidden",
			Options{},
			"invalid WebSocket URL: the browser throws a SyntaxError",
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Dialer(test.address, test.options)(t.Context(), "", "")
			require.ErrorIs(t, err, test.want)
			require.EqualError(t, err, test.text)
			assert.True(t, isPermanent(err))
		})
	}
}

// TestDrain proves that each write is a binary message [MQTT-6.0.0-1] of up to 16 KiB, and that the last one goes out
// before the end of the connection.
func TestDrain(t *testing.T) {
	server, conn := dial(t)

	for _, message := range []string{"\xC0\x00", string(make([]byte, 40_000)), "\xE0\x00"} {
		count, err := conn.Write([]byte(message))
		require.NoError(t, err)
		assert.Len(t, message, count)
	}

	require.NoError(t, conn.Close())
	assert.Equal(t, []int{1000}, server.closed(t))

	sent := server.sent()
	require.Len(t, sent, 5)

	for index, size := range []int{2, 16_384, 16_384, 7232, 2} {
		assert.Len(t, sent[index], size)
	}
}

// TestDrainWaits proves that a write waits while the browser has more than 16 KiB left to send, and that Close ends the
// wait.
func TestDrainWaits(t *testing.T) {
	for name, test := range map[string]struct {
		end  func(server *remote, conn net.Conn)
		want error
	}{
		"sent":   {func(server *remote, _ net.Conn) { server.object.Set("bufferedAmount", 16<<10) }, nil},
		"closed": {func(_ *remote, conn net.Conn) { _ = conn.Close() }, net.ErrClosed},
	} {
		t.Run(name, func(t *testing.T) {
			server, conn := dial(t)
			server.object.Set("bufferedAmount", 16<<10+1)

			result := start(func() error {
				_, err := conn.Write(make([]byte, 2*messageSize))

				return err
			})

			time.Sleep(5 * backlogTime)
			assert.Len(t, server.sent(), 1)
			assert.Empty(t, result)

			test.end(server, conn)
			require.ErrorIs(t, <-result, test.want)
		})
	}
}

// TestDrainSpeedsUp proves that more bytes can wait in the browser when it has sent all of them by the next look, up to
// 256 KiB.
func TestDrainSpeedsUp(t *testing.T) {
	server, conn := dial(t)

	for limit := 16 << 10; limit <= 256<<10; limit *= 2 {
		server.object.Set("bufferedAmount", limit+1)

		_, err := conn.Write([]byte("a"))
		require.NoError(t, err)

		result := start(func() error {
			_, failure := conn.Write([]byte("b"))

			return failure
		})

		time.Sleep(2 * backlogTime)
		assert.Empty(t, result, "%d bytes", limit)
		server.object.Set("bufferedAmount", 0)
		require.NoError(t, <-result)
	}

	server.object.Set("bufferedAmount", 256<<10+1)

	_, err := conn.Write([]byte("a"))
	require.NoError(t, err)
	require.NoError(t, conn.SetWriteDeadline(time.Now().Add(2*backlogTime)))

	_, err = conn.Write([]byte("b"))
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
}

// TestDrainBeforeClose proves that the bytes of a write go out when Close follows it at once, also when the write had to
// wait.
func TestDrainBeforeClose(t *testing.T) {
	server, conn := dial(t)
	server.object.Set("bufferedAmount", 16<<10+1)

	_, err := conn.Write([]byte("first"))
	require.NoError(t, err)

	result := start(func() error {
		_, failure := conn.Write([]byte("last"))

		return errors.Join(failure, conn.Close())
	})

	time.Sleep(2 * backlogTime)
	assert.Empty(t, result)
	server.object.Set("bufferedAmount", 0)
	require.NoError(t, <-result)
	assert.Equal(t, []int{1000}, server.closed(t))
	assert.Equal(t, []string{"first", "last"}, server.sent())
}

// TestDrainEnds proves that the end of the connection ends a write that waits, and that the write returns how much the
// browser has taken.
//
// The client can still read the last message, which can hold the reason for the end.
func TestDrainEnds(t *testing.T) {
	server, conn := dial(t)
	server.object.Set("bufferedAmount", 16<<10+1)

	var count int

	result := start(func() error {
		var err error

		count, err = conn.Write(make([]byte, 5*messageSize))

		return err
	})

	time.Sleep(5 * backlogTime)
	assert.Empty(t, result)

	server.send("refused")
	server.end(1000, "")
	require.ErrorIs(t, <-result, io.EOF)
	assert.Equal(t, 16<<10, count)
	assert.Len(t, server.sent(), 1)

	count, err := conn.Write([]byte("a"))
	require.ErrorIs(t, err, io.EOF)
	assert.Zero(t, count)

	got, err := io.ReadAll(conn)
	require.NoError(t, err)
	assert.Equal(t, "refused", string(got))
	assert.Equal(t, []int{1000}, server.closed(t))
}

// TestReceiveLimit proves that the connection ends when more than 16 MiB of several messages wait for the client, which
// still gets everything before the message that is too much.
//
// A message of any size can wait on its own.
func TestReceiveLimit(t *testing.T) {
	for name, sizes := range map[string][]int{"several": {1, 16<<20 - 1}, "one": {16<<20 + 1}} {
		t.Run(name, func(t *testing.T) {
			server, conn := dial(t)

			// The first message is on its way to the client, so it does not wait any more.
			server.send("a")
			time.Sleep(time.Millisecond)

			want := int64(1)

			for _, size := range sizes {
				server.send(string(make([]byte, size)))

				want += int64(size)
			}

			server.send("b")
			assert.Equal(t, []int{1000}, server.closed(t))

			count, err := io.Copy(io.Discard, conn)
			require.ErrorIs(t, err, errUnread)
			assert.Equal(t, want, count)
		})
	}
}
