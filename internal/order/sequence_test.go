// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package order

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
)

// TestSequence proves that the items are handled one at a time and in order, that a handler can add another
// one, and that adding never waits.
func TestSequence(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var (
			items   *Sequence[int]
			order   []int
			running int
		)

		items = NewSequence(func(item int) {
			running++

			assert.Equal(t, 1, running)

			if item == 2 {
				items.Add(4)
			}

			time.Sleep(time.Second)

			order = append(order, item)
			running--
		})

		begin := time.Now()

		items.Add(1)
		items.Add(2)
		items.Add(3)
		assert.Zero(t, time.Since(begin))
		time.Sleep(time.Minute)
		synctest.Wait()
		assert.Equal(t, []int{1, 2, 3, 4}, order)

		items.Add(5)
		time.Sleep(time.Minute)
		synctest.Wait()
		assert.Equal(t, []int{1, 2, 3, 4, 5}, order)
	})
}
