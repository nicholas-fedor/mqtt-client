module github.com/nicholas-fedor/mqtt-client/internal/interop

go 1.27

toolchain go1.27.5

require (
	github.com/nicholas-fedor/mqtt-client v0.0.0
	github.com/nicholas-fedor/mqtt-client/websocket v0.0.0
	github.com/stretchr/testify v1.12.1
)

require (
	github.com/coder/websocket v1.8.17 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/text v0.45.0 // indirect
)

// The tests are about the code of this repository.
replace (
	github.com/nicholas-fedor/mqtt-client => ../..
	github.com/nicholas-fedor/mqtt-client/websocket => ../../websocket
)
