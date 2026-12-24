// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package interop_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client"
)

// The variables that tell TestBrowser what to do.
const (
	urlVariable     = "MQTT_CLIENT_URL"
	versionVariable = "MQTT_CLIENT_VERSION"
	topicVariable   = "MQTT_CLIENT_TOPIC"
)

// browse runs TestBrowser in Node, which has the WebSocket object of a browser.
func browse(t *testing.T, broker *broker, version mqtt.Version, topic string) {
	t.Helper()

	root, err := exec.CommandContext(t.Context(), "go", "env", "GOROOT").Output()
	require.NoError(t, err)

	// Go has a script that calls Node with this stack size, but Windows cannot run it. The quotes are for Go, because its
	// path can have a space.
	node := "node --stack-size=8192 '" + filepath.Join(strings.TrimSpace(string(root)), "lib/wasm/wasm_exec_node.js") + "'"
	command := exec.CommandContext(t.Context(), "go", "test", "-count=1", "-run=^TestBrowser$", "-exec="+node, ".")

	command.Env = append(
		os.Environ(), "GOOS=js", "GOARCH=wasm", urlVariable+"="+broker.url,
		versionVariable+"="+strconv.Itoa(int(version)), topicVariable+"="+topic,
	)

	output, err := command.CombinedOutput()
	require.NoError(t, err, "%s", output)
}
