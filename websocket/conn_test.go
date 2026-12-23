// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package websocket

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// hijacker is a response that keeps the network connection when the WebSocket library takes it over.
type hijacker struct {
	http.ResponseWriter

	// conn is the network connection.
	conn net.Conn
}

// slowConn is a network connection that sends 16 KiB per second.
type slowConn struct {
	net.Conn
}

// errStub is an error for the tests.
var errStub = errors.New("stub")

// Write writes to the connection.
func (s slowConn) Write(buffer []byte) (int, error) {
	time.Sleep(time.Duration(len(buffer)) * time.Second >> 14)

	return s.Conn.Write(buffer)
}

// Hijack hands over the network connection.
func (h *hijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, buffers, err := http.NewResponseController(h.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}

	h.conn = conn

	return conn, buffers, nil
}

// start makes a call on its own, and returns its result.
func start(call func() error) <-chan error {
	result := make(chan error, 1)

	go func() { result <- call() }()

	return result
}

// closing returns the error with which a read of the broker ends.
func closing(t *testing.T, broker *websocket.Conn) <-chan error {
	t.Helper()

	return start(func() error {
		_, _, err := broker.Read(t.Context())

		return err
	})
}

// TestWrite proves that each write is one binary message, unless it is large [MQTT-6.0.0-1].
func TestWrite(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		broker, conn := connected(t)

		for _, packets := range []string{"\xC0\x00", "\xC0\x00\xE0\x00"} {
			result := start(func() error {
				_, err := conn.Write([]byte(packets))

				return err
			})

			kind, message, err := broker.Read(t.Context())
			require.NoError(t, err)
			require.NoError(t, <-result)
			assert.Equal(t, websocket.MessageBinary, kind)
			assert.Equal(t, packets, string(message))
		}
	})
}

// TestWriteLarge proves that the bytes of a large write arrive in order, as several messages of up to 16 KiB.
func TestWriteLarge(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		broker, conn := connected(t)
		packets := bytes.Repeat([]byte("0123456789"), 4000)

		written, err := conn.Write(packets)
		require.NoError(t, err)
		assert.Len(t, packets, written)

		rest := packets

		for _, size := range []int{16384, 16384, 7232} {
			_, message, failure := broker.Read(t.Context())
			require.NoError(t, failure)
			assert.Equal(t, rest[:size], message)

			rest = rest[size:]
		}

		require.NoError(t, conn.Close())

		written, err = conn.Write(packets)
		require.Error(t, err)
		assert.Zero(t, written)
	})
}

// TestWriteAnswersAPing proves that the answer to a ping of the broker does not wait for the end of a large write. The
// connection would end otherwise.
func TestWriteAnswersAPing(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server, _, conns := serve(t, "mqtt")
		client := server.Client()
		transport, ok := client.Transport.(*http.Transport)
		require.True(t, ok)

		open := transport.DialContext
		transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, err := open(ctx, network, address)
			if err != nil {
				return nil, err
			}

			return slowConn{Conn: conn}, nil
		}

		conn, err := Dialer("ws://example.com", Options{Header: nil, HTTPClient: client})(t.Context(), "", "")
		require.NoError(t, err)

		broker := <-conns
		ended := start(func() error {
			_, err := conn.Read(make([]byte, 1))

			return err
		})
		written := start(func() error {
			_, err := conn.Write(make([]byte, 200_000))

			return err
		})

		// The ping arrives during the write.
		time.Sleep(time.Second)

		broker.SetReadLimit(-1)

		reading := start(func() error {
			for {
				_, _, err := broker.Read(t.Context())
				if err != nil {
					return err
				}
			}
		})

		assert.NoError(t, broker.Ping(t.Context()))
		assert.NoError(t, <-written)
		require.NoError(t, broker.CloseNow())
		require.Error(t, <-reading)
		require.Error(t, <-ended)
		_ = conn.Close()
	})
}

// TestRead proves that the bytes of the packets arrive in order, however the broker spreads them over messages and
// frames [MQTT-6.0.0-2].
func TestRead(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		broker, conn := connected(t)

		go func() {
			assert.NoError(t, broker.Write(t.Context(), websocket.MessageBinary, []byte("two packets, and")))
			assert.NoError(t, broker.Write(t.Context(), websocket.MessageBinary, nil))

			fragmented, err := broker.Writer(t.Context(), websocket.MessageBinary)
			assert.NoError(t, err)

			for _, part := range []string{" a third", " one"} {
				_, err = io.WriteString(fragmented, part)
				assert.NoError(t, err)
			}

			assert.NoError(t, fragmented.Close())
			assert.NoError(t, broker.Close(websocket.StatusNormalClosure, ""))
		}()

		received, err := io.ReadAll(conn)
		require.NoError(t, err)
		assert.Equal(t, "two packets, and a third one", string(received))
	})
}

// TestReadLargeMessage proves that there is no limit for a message of the broker. The client has its own.
func TestReadLargeMessage(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		broker, conn := connected(t)
		message := make([]byte, 1<<20)
		result := start(func() error { return broker.Write(t.Context(), websocket.MessageBinary, message) })

		_, err := io.ReadFull(conn, make([]byte, len(message)))
		require.NoError(t, err)
		require.NoError(t, <-result)
	})
}

// TestReadPartOfAMessage proves that a read returns while most of a large message is still on its way. The client
// would take the broker for dead otherwise.
func TestReadPartOfAMessage(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		hijacker := &hijacker{ResponseWriter: nil, conn: nil}
		server := httptest.NewTestServer(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			hijacker.ResponseWriter = writer

			_, err := websocket.Accept(hijacker, request, &websocket.AcceptOptions{Subprotocols: []string{"mqtt"}})
			assert.NoError(t, err)

			// The header of a binary message of 1 MiB, and its first bytes.
			_, err = hijacker.conn.Write(append([]byte{0x82, 127, 0, 0, 0, 0, 0, 0x10, 0, 0}, make([]byte, 5000)...))
			assert.NoError(t, err)
		}))

		conn, err := dial(t.Context(), server)
		require.NoError(t, err)

		read, err := conn.Read(make([]byte, 1<<20))
		require.NoError(t, err)
		assert.Equal(t, 4096, read)

		require.NoError(t, hijacker.conn.Close())
		_ = conn.Close()
	})
}

// TestCloseAfterPartOfAMessage proves that Close ends a read and the network connection when the broker never sends
// the rest of a message.
func TestCloseAfterPartOfAMessage(t *testing.T) {
	t.Parallel()

	for name, message := range map[string][]byte{
		"binary": {0x82, 100, 0xD0, 0x00},
		"text":   {0x81, 100, 0xD0, 0x00},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ended := make(chan struct{})
				server := httptest.NewTestServer(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
					hijacker := &hijacker{ResponseWriter: writer, conn: nil}

					_, err := websocket.Accept(hijacker, request, &websocket.AcceptOptions{Subprotocols: []string{"mqtt"}})
					assert.NoError(t, err)

					_, err = hijacker.conn.Write(message)
					assert.NoError(t, err)

					_, _ = io.Copy(io.Discard, hijacker.conn)

					close(ended)
				}))

				conn, err := dial(t.Context(), server)
				require.NoError(t, err)

				read := start(func() error {
					_, err := conn.Read(make([]byte, 2))

					return err
				})

				synctest.Wait()

				begin := time.Now()

				require.NoError(t, conn.Close())
				<-read
				<-ended
				assert.Equal(t, time.Second, time.Since(begin))
			})
		})
	}
}

// TestReadText proves that a message that is not binary closes the connection [MQTT-6.0.0-1].
func TestReadText(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		broker, conn := connected(t)
		sent := start(func() error { return broker.Write(t.Context(), websocket.MessageText, []byte("\xC0\x00")) })
		closed := closing(t, broker)

		_, err := conn.Read(make([]byte, 10))
		require.Error(t, err)
		require.NoError(t, <-sent)
		assert.Equal(t, websocket.StatusUnsupportedData, websocket.CloseStatus(<-closed))

		_, err = conn.Write([]byte("\xC0\x00"))
		require.Error(t, err)
	})
}

// TestClose proves that the broker learns that the connection ends in good order, and that a read ends.
func TestClose(t *testing.T) {
	t.Parallel()

	t.Run("idle", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			broker, conn := connected(t)
			closed := closing(t, broker)
			begin := time.Now()

			require.NoError(t, conn.Close())
			assert.Zero(t, time.Since(begin))
			assert.Equal(t, websocket.StatusNormalClosure, websocket.CloseStatus(<-closed))
		})
	})

	t.Run("during a read", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			_, conn := connected(t)
			ended := start(func() error {
				_, err := conn.Read(make([]byte, 10))

				return err
			})

			synctest.Wait()

			begin := time.Now()

			_ = conn.Close()
			require.Error(t, <-ended)
			assert.Zero(t, time.Since(begin))
		})
	})

	t.Run("silent broker", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			_, conn := connected(t)
			begin := time.Now()

			require.NoError(t, conn.Close())
			assert.Equal(t, time.Second, time.Since(begin))

			require.ErrorIs(t, conn.Close(), net.ErrClosed)
			assert.Equal(t, time.Second, time.Since(begin))
		})
	})
}
