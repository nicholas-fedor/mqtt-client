// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package wire

import "net"

// EndingConn is a connection whose reads fail with an error of the test once it has ended.
type EndingConn struct {
	net.Conn

	// End is the error.
	End error
}

// Read reads from the connection.
//
// Parameters:
//   - data: takes the bytes.
//
// Returns:
//   - int: the number of bytes.
//   - error: the error of the test when the read fails, or nil.
func (e *EndingConn) Read(data []byte) (int, error) {
	count, err := e.Conn.Read(data)
	if err != nil {
		err = e.End
	}

	return count, err
}
