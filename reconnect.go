// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"fmt"
	"time"
)

// NoRetry is the [Config.Retry] that never tries again. A lost connection then stops the client.
//
// Returns:
//   - [time.Duration]: 0.
//   - bool: false.
func NoRetry(int, error) (time.Duration, bool) {
	return 0, false
}

// run keeps the client connected until it stops.
//
// Parameters:
//   - line: the first connection, which is in use already.
func (c *Client) run(line *line) {
	defer c.rest()

	for {
		begin := time.Now()
		reason := line.transport.Run()

		c.lose(reason)

		opened, err := c.opener.Reopen(c.life, reason, time.Since(begin))
		if err != nil {
			c.stop(fmt.Errorf("%w: %w", ErrClosed, err))

			break
		}

		line = c.use(opened)
	}

	// The application can have acknowledged messages since the last connection.
	err := c.session.Flush()
	if err != nil {
		c.report(err)
	}
}
