// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import "strings"

const (
	// separator divides a topic into levels.
	separator = "/"
	// singleLevel matches any one level.
	singleLevel = "+"
	// multiLevel matches any number of levels.
	multiLevel = "#"
	// sharePrefix starts the filter of a shared subscription.
	sharePrefix = "$share/"
)

// Match reports whether a topic filter matches a topic name.
//
// The filter of a shared subscription matches by the part after its share name. A filter that starts
// with a wildcard does not match a name that starts with a $ character. Both topics have to be valid.
//
// Parameters:
//   - filter: the topic filter.
//   - name: the topic name.
//
// Returns:
//   - bool: true when the filter matches.
func Match(filter, name string) bool {
	_, filter = SplitShare(filter)

	if strings.HasPrefix(name, "$") && !strings.HasPrefix(filter, "$") {
		return false
	}

	for {
		filterLevel, filterRest, filterGoesOn := strings.Cut(filter, separator)
		if filterLevel == multiLevel {
			return true
		}

		nameLevel, nameRest, nameGoesOn := strings.Cut(name, separator)
		if filterLevel != singleLevel && filterLevel != nameLevel {
			return false
		}

		// A multi-level wildcard also matches its parent level.
		if !nameGoesOn {
			return !filterGoesOn || filterRest == multiLevel
		}

		if !filterGoesOn {
			return false
		}

		filter, name = filterRest, nameRest
	}
}

// SplitShare splits the filter of a shared subscription into its share name and its topic filter.
//
// Parameters:
//   - filter: any topic filter, such as "$share/workers/jobs/#".
//
// Returns:
//   - share: the share name, such as "workers". It is empty when the subscription is not shared.
//   - rest: the topic filter that selects the messages, such as "jobs/#".
func SplitShare(filter string) (share, rest string) { //nolint:nonamedreturns // Same-type returns need names.
	shared, found := strings.CutPrefix(filter, sharePrefix)
	if !found {
		return "", filter
	}

	share, rest, found = strings.Cut(shared, separator)
	if !found {
		return "", filter
	}

	return share, rest
}

// ValidateTopicFilter checks a topic filter, including that of a shared subscription.
//
// Parameters:
//   - filter: the topic filter.
//
// Returns:
//   - error: an [ErrMalformed] that says what is wrong, or nil.
func ValidateTopicFilter(filter string) error {
	err := validateString("topic filter", filter)
	if err != nil {
		return err
	}

	return checkTopicFilter(filter)
}

// ValidateTopicName checks a topic name, which is the topic of a message.
//
// Parameters:
//   - name: the topic name.
//
// Returns:
//   - error: an [ErrMalformed] that says what is wrong, or nil.
func ValidateTopicName(name string) error {
	err := validateString("topic name", name)
	if err != nil {
		return err
	}

	return checkTopicName(name)
}

// checkTopicFilter checks what a topic filter needs beyond being a string.
//
// Parameters:
//   - filter: the topic filter.
//
// Returns:
//   - error: an [ErrMalformed] that says what is wrong, or nil.
func checkTopicFilter(filter string) error {
	if filter == "" {
		return malformedf("topic filter is empty")
	}

	if strings.HasPrefix(filter, sharePrefix) {
		share, rest := SplitShare(filter)
		if share == "" || rest == "" {
			return malformedf("topic filter needs a share name and a filter after it")
		}

		if hasWildcard(share) {
			return malformedf("topic filter has a wildcard in its share name")
		}

		filter = rest
	}

	return checkWildcards(filter)
}

// checkTopicName checks what a topic name needs beyond being a string.
//
// Parameters:
//   - name: the topic name.
//
// Returns:
//   - error: an [ErrMalformed] that says what is wrong, or nil.
func checkTopicName(name string) error {
	if name == "" {
		return malformedf("topic name is empty")
	}

	if hasWildcard(name) {
		return malformedf("topic name has a wildcard")
	}

	return nil
}

// hasWildcard reports whether a topic holds a wildcard character.
//
// Parameters:
//   - topic: the topic.
//
// Returns:
//   - bool: true when it does.
func hasWildcard(topic string) bool {
	return strings.Contains(topic, singleLevel) || strings.Contains(topic, multiLevel)
}

// checkWildcards checks the places of the wildcards in a topic filter.
//
// Parameters:
//   - filter: the topic filter, without a share name.
//
// Returns:
//   - error: an [ErrMalformed] that says what is wrong, or nil.
func checkWildcards(filter string) error {
	for level := range strings.SplitSeq(filter, separator) {
		if len(level) > 1 && hasWildcard(level) {
			return malformedf("topic filter has a wildcard that shares its level")
		}
	}

	if strings.Contains(strings.TrimSuffix(filter, multiLevel), multiLevel) {
		return malformedf("topic filter goes on after its multi-level wildcard")
	}

	return nil
}
