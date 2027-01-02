// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// slowConn is a network connection that sends 16 KiB per second.
type slowConn struct {
	net.Conn
}

// Write writes to the connection.
func (s slowConn) Write(buffer []byte) (int, error) {
	time.Sleep(time.Duration(len(buffer)) * time.Second >> 14)

	return s.Conn.Write(buffer)
}

// brokenConn is a connection whose writes fail, while its read still gets to the reason of the server.
type brokenConn struct {
	net.Conn

	// failure is the error of a write.
	failure error
	// arrival is how long the read takes.
	arrival time.Duration
}

// Read returns the reason of the server.
func (b brokenConn) Read([]byte) (int, error) {
	time.Sleep(b.arrival)

	return 0, websocket.CloseError{Code: websocket.StatusMessageTooBig, Reason: "too big"}
}

// Write fails.
func (b brokenConn) Write([]byte) (int, error) { return 0, b.failure }

// deadlineConn is a connection that keeps the deadline that was set last.
type deadlineConn struct {
	net.Conn

	// last is the deadline.
	last *atomic.Pointer[time.Time]
}

// SetDeadline keeps the deadline, after another goroutine had the chance to run.
func (d deadlineConn) SetDeadline(deadline time.Time) error {
	runtime.Gosched()
	d.last.Store(&deadline)

	return nil
}

// SetWriteDeadline does the same.
func (d deadlineConn) SetWriteDeadline(deadline time.Time) error { return d.SetDeadline(deadline) }

// TestWrite proves that each write is one binary message, unless it is large [MQTT-6.0.0-1].
func TestWrite(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		broker, conn := connected(t)

		for _, packets := range []string{"\xC0\x00", "\xC0\x00\xE0\x00"} {
			result := start(func() error { return second(conn.Write([]byte(packets))) })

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

// TestWriteAnswersAPing proves that the answer to a ping of the broker does not wait for the end of a large write.
//
// The connection would end otherwise.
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
		ended := start(func() error { return second(conn.Read(make([]byte, 1))) })
		written := start(func() error { return second(conn.Write(make([]byte, 200_000))) })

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

// TestWriteRefused proves that a write tells why the server closed the connection during it.
func TestWriteRefused(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		broker, conn := connected(t)
		ended := start(func() error { return second(conn.Read(make([]byte, 1))) })
		written := start(func() error { return second(conn.Write(make([]byte, 4<<20))) })

		_, _, err := broker.Read(t.Context())
		require.NoError(t, err)

		_ = broker.Close(websocket.StatusMessageTooBig, "too big")

		for _, result := range []<-chan error{written, ended} {
			failure, ok := errors.AsType[*CloseError](<-result)
			require.True(t, ok)
			assert.Equal(t, 1009, failure.Code)
			assert.Equal(t, "too big", failure.Reason)
		}
	})
}

// TestWriteCutOff proves that a write that fails waits up to a second for the reason that a read is about to get.
func TestWriteCutOff(t *testing.T) {
	t.Parallel()

	// The cases hold the error of the write, when the read gets the reason, how long the write waits for it, and whether
	// the write returns it.
	for name, test := range map[string]struct {
		failure error
		arrival time.Duration
		wait    time.Duration
		refused bool
	}{
		"reason arrives":   {io.ErrClosedPipe, time.Millisecond, time.Millisecond, true},
		"silent server":    {io.ErrClosedPipe, time.Minute, time.Second, false},
		"after a deadline": {context.DeadlineExceeded, time.Minute, 0, false},
		// The library cancels a write that is under way when its deadline passes.
		"at a deadline": {context.Canceled, time.Minute, 0, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				conn := newConn(brokenConn{arrival: test.arrival, failure: test.failure}, nil)
				ended := start(func() error { return second(conn.Read(make([]byte, 1))) })

				synctest.Wait()

				begin := time.Now()
				err := second(conn.Write([]byte("\xC0\x00")))
				assert.Equal(t, test.wait, time.Since(begin))

				failure, refused := errors.AsType[*CloseError](err)
				require.Equal(t, test.refused, refused)

				if refused {
					assert.Equal(t, 1009, failure.Code)
				} else {
					require.ErrorIs(t, err, test.failure)
				}

				require.Error(t, <-ended)
			})
		})
	}
}

// TestWriteCutOffWithADeadline proves that a write that waits for the reason of the server keeps to its deadline.
func TestWriteCutOffWithADeadline(t *testing.T) {
	t.Parallel()

	const (
		soon  = 300 * time.Millisecond
		later = 600 * time.Millisecond
	)

	// The cases hold the deadline before the write, the one that is set after 100 ms, and how long the write waits. Zero
	// is no deadline.
	for name, test := range map[string]struct {
		before time.Duration
		during time.Duration
		wait   time.Duration
	}{
		"kept":            {soon, soon, soon},
		"set in the wait": {0, soon, soon},
		"moved forward":   {later, soon, soon},
		"moved back":      {soon, later, later},
		"removed":         {soon, 0, time.Second},
		"passed already":  {0, time.Millisecond, 100 * time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				// The pipe only takes the deadlines.
				pipe, _ := net.Pipe()
				conn := newConn(brokenConn{Conn: pipe, arrival: time.Minute, failure: io.ErrClosedPipe}, nil)
				begin := time.Now()
				deadline := func(after time.Duration) time.Time {
					if after == 0 {
						return time.Time{}
					}

					return begin.Add(after)
				}

				require.NoError(t, conn.SetDeadline(deadline(test.before)))

				ended := start(func() error { return second(conn.Read(make([]byte, 1))) })

				synctest.Wait()

				written := start(func() error { return second(conn.Write([]byte("\xC0\x00"))) })

				time.Sleep(100 * time.Millisecond)
				require.NoError(t, conn.SetWriteDeadline(deadline(test.during)))
				require.ErrorIs(t, <-written, io.ErrClosedPipe)
				assert.Equal(t, test.wait, time.Since(begin))
				require.Error(t, <-ended)
			})
		})
	}
}

// TestWriteCutOffWithoutARead proves that a write that fails does not wait when nothing has read from the connection.
func TestWriteCutOffWithoutARead(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		conn := newConn(brokenConn{failure: io.ErrClosedPipe}, nil)
		begin := time.Now()

		require.ErrorIs(t, second(conn.Write([]byte("\xC0\x00"))), io.ErrClosedPipe)
		assert.Zero(t, time.Since(begin))
	})
}

// TestSetDeadlineTogether proves that the wait of a failed write and the library keep to the same deadline when two
// goroutines set one.
func TestSetDeadlineTogether(t *testing.T) {
	t.Parallel()

	for range 200 {
		var last atomic.Pointer[time.Time]

		conn := newConn(deadlineConn{last: &last}, nil)
		base := time.Now()

		var setters sync.WaitGroup

		setters.Go(func() { assert.NoError(t, conn.SetDeadline(base.Add(time.Hour))) })
		setters.Go(func() { assert.NoError(t, conn.SetWriteDeadline(base.Add(time.Minute))) })
		setters.Wait()

		assert.Equal(t, *last.Load(), conn.limit.at)
	}
}

// TestCloseDuringAFailedWrite proves that Close ends a write that waits for the reason of the server.
func TestCloseDuringAFailedWrite(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		broker, opened := connected(t)
		conn, ok := opened.(*conn)
		require.True(t, ok)

		sent := start(func() error { return broker.Write(t.Context(), websocket.MessageBinary, []byte("a")) })

		_, err := conn.Read(make([]byte, 1))
		require.NoError(t, err)
		require.NoError(t, <-sent)

		// The connection breaks while nothing reads from it.
		require.NoError(t, conn.network.Close())

		begin := time.Now()
		written := start(func() error { return second(conn.Write([]byte("\xC0\x00"))) })

		synctest.Wait()

		_ = conn.Close()
		require.Error(t, <-written)
		assert.Zero(t, time.Since(begin))
	})
}

// TestWriteRefusedAfterAReadDeadline proves that a write tells the reason of the server also when a read ran out of
// time before.
func TestWriteRefusedAfterAReadDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		broker, conn := connected(t)

		require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
		time.Sleep(2 * time.Second)

		_, err := conn.Read(make([]byte, 1))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NoError(t, conn.SetReadDeadline(time.Time{}))

		closed := start(func() error { return broker.Close(websocket.StatusPolicyViolation, "no") })

		_, err = conn.Read(make([]byte, 1))
		require.ErrorAs(t, err, new(*CloseError))
		require.NoError(t, <-closed)

		_, err = conn.Write([]byte("\xC0\x00"))
		require.ErrorAs(t, err, new(*CloseError))
	})
}
