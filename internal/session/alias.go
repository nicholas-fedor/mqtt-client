// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

// aliases assigns topic aliases to the topics of the packets to the broker.
//
// When all are taken, a new topic takes the one that was assigned first.
type aliases struct {
	// numbers holds the alias of each topic.
	numbers map[string]uint16
	// topics holds the topic of each alias. Alias 1 is the first.
	topics []string
	// next is the position of the alias to assign next.
	next int
	// maximum is the highest alias, or 0 for none.
	maximum uint16
}

// minAliasTopic is the length of the shortest topic that gets an alias. The alias itself takes three
// bytes.
const minAliasTopic = 4

// newAliases returns aliases that are not assigned.
//
// Parameters:
//   - maximum: the highest alias, or 0 for none.
//
// Returns:
//   - aliases: the aliases.
func newAliases(maximum uint16) aliases {
	return aliases{numbers: map[string]uint16{}, topics: nil, next: 0, maximum: maximum}
}

// assign gives a topic the alias that [aliases.find] returned for it.
//
// Parameters:
//   - topic: the topic.
//   - alias: the alias.
func (a *aliases) assign(topic string, alias uint16) {
	position := int(alias) - 1
	if position == len(a.topics) {
		a.topics = append(a.topics, "")
	}

	delete(a.numbers, a.topics[position])

	a.topics[position] = topic
	a.numbers[topic] = alias
	a.next = (position + 1) % int(a.maximum)
}

// find returns the alias for a topic.
//
// Parameters:
//   - topic: the topic.
//
// Returns:
//   - uint16: the alias, or 0 when the topic gets none.
//   - bool: true when the broker knows the alias. The caller otherwise has to send the topic with it and
//     then assign it.
func (a *aliases) find(topic string) (uint16, bool) {
	if a.maximum == 0 || len(topic) < minAliasTopic {
		return 0, false
	}

	alias, known := a.numbers[topic]
	if known {
		return alias, true
	}

	return uint16(a.next) + 1, false //nolint:gosec // The position is below the maximum.
}
