// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package interop_test

import (
	"os"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client"
)

// TestBrowser runs the scenarios that need no more than a browser has.
//
// TestBrokers starts it for each broker.
func TestBrowser(t *testing.T) {
	t.Parallel()

	broker := &broker{name: "", address: "", url: os.Getenv(urlVariable), versions: nil}
	if broker.url == "" {
		t.Skip(urlVariable + " does not name a broker")
	}

	version, err := strconv.Atoi(os.Getenv(versionVariable))
	require.NoError(t, err)

	for _, scenario := range scenarios() {
		if scenario.host {
			continue
		}

		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()
			scenario.run(t, broker, mqtt.Version(version), os.Getenv(topicVariable)+"/"+scenario.name)
		})
	}
}
