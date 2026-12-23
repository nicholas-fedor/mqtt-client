// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
)

// TestHooks proves that the calls run one at a time and in order, that a call can add another one, and
// that adding never waits.
func TestHooks(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var (
			calls   hooks
			order   []int
			running int
		)

		note := func(number int) func() {
			return func() {
				running++

				assert.Equal(t, 1, running)
				time.Sleep(time.Second)

				order = append(order, number)
				running--
			}
		}

		calls.add(note(1))
		calls.add(func() { calls.add(note(3)) })
		calls.add(note(2))
		time.Sleep(time.Minute)
		synctest.Wait()
		assert.Equal(t, []int{1, 2, 3}, order)

		calls.add(note(4))
		time.Sleep(time.Minute)
		synctest.Wait()
		assert.Equal(t, []int{1, 2, 3, 4}, order)
	})
}
