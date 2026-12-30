// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"bufio"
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

// Hijack hands over the network connection.
func (h *hijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, buffers, err := http.NewResponseController(h.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}

	h.conn = conn

	return conn, buffers, nil
}

// closing returns the error with which a read of the broker ends.
func closing(t *testing.T, broker *websocket.Conn) <-chan error {
	t.Helper()

	return start(func() error {
		_, _, err := broker.Read(t.Context())

		return err
	})
}

// second returns the error of a read or a write.
func second(_ int, err error) error { return err }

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

	// The cases hold the start of a message that says it has 100 bytes.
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

				read := start(func() error { return second(conn.Read(make([]byte, 2))) })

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

// TestReadRefused proves that a read tells why the server closed the connection.
//
// The text and the error of the library stay.
func TestReadRefused(t *testing.T) {
	t.Parallel()

	// The cases hold the reason of the server, and the end of the text of the error.
	for name, test := range map[string]struct {
		reason string
		text   string
	}{
		"with a reason":    {"no\n\"entry\"", `status = StatusPolicyViolation and reason = "no\n\"entry\""`},
		"without a reason": {"", `status = StatusPolicyViolation and reason = ""`},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				broker, conn := connected(t)
				closed := start(func() error { return broker.Close(websocket.StatusPolicyViolation, test.reason) })

				_, err := conn.Read(make([]byte, 10))
				require.ErrorContains(t, err, test.text)
				assert.Equal(t, websocket.StatusPolicyViolation, websocket.CloseStatus(err))

				failure, ok := errors.AsType[*CloseError](err)
				require.True(t, ok)
				assert.Equal(t, 1008, failure.Code)
				assert.Equal(t, test.reason, failure.Reason)
				require.NoError(t, <-closed)
			})
		})
	}
}

// TestReadWithoutAnError proves that a server that reports no error gives no CloseError.
func TestReadWithoutAnError(t *testing.T) {
	t.Parallel()

	// The cases hold the status codes of an end that is no error.
	for name, code := range map[string]websocket.StatusCode{
		"in good order":    websocket.StatusNormalClosure,
		"server goes away": websocket.StatusGoingAway,
		"without a status": websocket.StatusNoStatusRcvd,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				broker, conn := connected(t)
				closed := start(func() error { return broker.Close(code, "") })

				_, err := conn.Read(make([]byte, 10))
				require.Error(t, err)

				_, refused := errors.AsType[*CloseError](err)
				assert.False(t, refused)
				<-closed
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
			ended := start(func() error { return second(conn.Read(make([]byte, 10))) })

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
