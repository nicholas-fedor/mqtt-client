# Contributing to mqtt-client

Thank you for helping with the client. This guide explains how to work on it and test it. Coding agents also follow [AGENTS.md](AGENTS.md).

## Contents

- [Contents](#contents)
- [Setup](#setup)
- [The Gate](#the-gate)
- [Other Tasks](#other-tasks)
- [Modules](#modules)
- [Packages](#packages)
- [Client Rules](#client-rules)
  - [Conformance](#conformance)
  - [Dependencies](#dependencies)
  - [Untrusted Input](#untrusted-input)
  - [Blocking](#blocking)
  - [Sources](#sources)
- [Code Style](#code-style)
- [Tests](#tests)
- [Documentation](#documentation)
- [Commit Messages](#commit-messages)
- [Pull Requests](#pull-requests)
- [Semantic Releases](#semantic-releases)
- [AI-Assisted Contributions](#ai-assisted-contributions)
- [License](#license)

## Setup

| Tool | Needed for |
| --- | --- |
| [Go](https://go.dev/dl/), the version in `go.mod` | Building and testing |
| [Task](https://taskfile.dev) | Running the tasks |
| [golangci-lint](https://golangci-lint.run) v2 | `task fmt` and `task lint` |
| [betteralign](https://github.com/dkorunic/betteralign) | Aligning struct fields in `task fmt` and `task lint` |
| [govulncheck](https://pkg.go.dev/golang.org/x/vuln/cmd/govulncheck) | `task vuln` |
| [Node.js](https://nodejs.org) 22 or later | The tests for browsers in `task test` and `task test:brokers` |

```sh
git clone https://github.com/nicholas-fedor/mqtt-client.git
cd mqtt-client
task check
```

The race detector needs cgo and a C toolchain. Where there is none, set `MQTT_CLIENT_RACE` to an empty value.

## The Gate

Every change must pass `task check`. It runs these tasks in order:

1. `fmt` formats the code with golangci-lint and aligns struct fields with betteralign.
2. `vet` runs go vet for the host, then for linux/arm64, linux/386, darwin/arm64, windows/amd64 and js/wasm.
3. `modernize` fails when `go fix` suggests a change. `FIX=true task modernize` applies them.
4. `test` runs every test with the race detector, then the tests for browsers in Node. It fails below 80% coverage.
5. `lint` checks that `go.mod` is tidy, then runs golangci-lint and betteralign for the host and for js/wasm. It must report 0 issues.
6. `vuln` reports known vulnerabilities with govulncheck.

CI runs the tests on Linux, macOS and Windows. Those against brokers and those for browsers run on Linux. It also runs golangci-lint, gosec and govulncheck. It has no coverage gate, so only `task check` runs the whole gate.

## Other Tasks

| Task | What it does |
| --- | --- |
| `task bench` | Runs the benchmarks with allocation counts |
| `task test:browser` | Runs only the tests for browsers |
| `task test:brokers` | Tests the client against Mosquitto, EMQX and NATS in containers. It needs Docker Compose, or the command in `MQTT_CLIENT_COMPOSE` |
| `task fuzz` | Runs each fuzz target for 30 seconds. `FUZZTIME=10m` sets another length |
| `task update` | Updates every dependency to its latest release and tidies each `go.mod` |
| `task clean` | Removes the coverage profiles |

## Modules

The repository holds more than one Go module. The core module is at the root and depends on nothing but the standard library. A part that needs another dependency is a nested module with its own `go.mod`. Go commands stop at the edge of a module, so each task runs in every module. The CI workflows name the modules, so a new one is added to each of them.

`internal/interop` is a module because its tests need both the client and the `websocket` module. It holds no production code, so it is never released and the security scans leave it out.

## Packages

The public packages are `mqtt` at the root, `packet`, `filestore`, `mqtttest` and `websocket`. The [README](README.md#packages) lists them, and their package documentation describes them.

| Internal package | Role |
| --- | --- |
| `internal/session` | Holds the session, shares it between goroutines and stores it |
| `internal/supervisor` | Keeps the client connected across connections until it stops, and decides whether and when to try again |
| `internal/link` | Runs one connection, from the dialing to the last packet |
| `internal/inbox` | Passes the received messages to the handler, and drops those that nobody handles |
| `filestore/internal/journal` | Has the format of the file that holds a session |
| `websocket/internal/proxy` | Sends the HTTP requests of an attempt to connect, through a proxy if there is one |
| `internal/errtext` | Keeps the text of others in errors short and on one line |
| `internal/order` | Lets callers and items go one at a time, in the order in which they come |
| `internal/interop` | Tests against brokers in containers |
| `internal/wire` | A scripted broker for the tests of the client, with its own field definitions |

## Client Rules

These rules keep the client's goals. [Design](docs/design.md) gives the reasons for each.

### Conformance

The client meets every requirement that MQTT 5.0 and 3.1.1 place on a client. [Conformance](docs/conformance.md) lists each one by its number, with the test that proves it. A change that meets a requirement updates its row in the same commit.

An option that a connection cannot carry is an error. Never drop one silently.

### Dependencies

Production code in the core module imports only the standard library and the module's own packages. The `websocket` module does not import the core module, so each can be updated on its own. Its part for browsers imports only the standard library. Its `internal/proxy` package does not import the WebSocket library. `packet` imports nothing of the module, `filestore` only its own `internal` package, and `mqtttest` only `packet`. Tests may also import testify. depguard enforces these rules.

### Untrusted Input

Everything a broker sends is untrusted. A length or a limit in a packet never sizes an allocation. Bound it by the bytes that arrive.

### Blocking

- The goroutine that reads the connection never waits for a handler or for a caller.
- Every call that waits takes a context. It also ends when the client stops.
- A read deadline only ends a connection. Never use one to wake the reader, since some connections cannot be used after a deadline has passed.
- Each write to the connection holds one or more whole packets and is never empty.

### Sources

Code comments cite no sources, except the number of a requirement in a test. [References](docs/references.md) lists every source, and [Provenance](docs/provenance.md) says what each part was written from. Code adapted from another project gets a row in Provenance with its licence. Any source may be studied for how it behaves. Code is adapted only from sources in the public domain or under a permissive licence, such as MIT, BSD, ISC or Apache-2.0. Code under the GPL, LGPL, MPL or EPL is never adapted.

## Code Style

- Every Go file starts with the copyright line and `SPDX-License-Identifier: Apache-2.0`.
- Every package has a `doc.go`. Every declaration has a doc comment, with `Parameters:` and `Returns:` sections on functions and methods.
- A doc comment opens with a one-sentence summary. Details go in a paragraph of their own.
- Comments describe what the code does now and why, never its history.
- Names follow the vocabulary of the specification. A type is named for the data it holds, never for an operation or a feature.
- Errors are package sentinels such as `ErrMalformed`, wrapped with `%w` and checked with `errors.Is`.
- Struct literals set every field, and every `switch` has a `default`.
- Lines stay within 120 columns, and files within 400 lines.
- Imports form three groups: the standard library, third-party modules, then `github.com/nicholas-fedor/mqtt-client`.
- Every `//nolint` names the linter and gives a reason.

## Tests

Each production file has a white-box test file. A package can also have the other files below.

| File | Holds |
| --- | --- |
| `<file>_test.go` | White-box tests of one production file |
| `<pkg>_integration_test.go` | Black-box tests that use only the package's exported API |
| `<pkg>_fuzz_test.go` | Fuzz targets |
| `<pkg>_benchmark_test.go` | Benchmarks of the paths that every message takes |
| `<pkg>_example_test.go` | Examples of a public package's API |
| `<pkg>_<topic>_example_test.go` | One example that the documentation shows as a whole file |

- **Style:** tests are table-driven with `t.Run` and call `t.Parallel()` wherever it is safe. Every test, table and helper has a doc comment. testify's `require` makes fatal checks and `assert` the rest. Examples use only the standard library for their checks, so that a reader can copy them. Tests have no `Parameters:` and `Returns:` sections, and their struct literals set only the fields that matter.
- **Requirements:** a test that proves a requirement names its number, such as `MQTT-3.1.2-20`, in its doc comment or in the name of the case.
- **Bytes:** tests of the client compare the bytes on the connection with those of `internal/wire`. It does not use `packet`, so a mistake in one shows up against the other. `mqtttest` does use `packet`, so it is not for these tests.
- **Time:** tests that depend on time use `testing/synctest`. Only the tests against brokers and those for browsers wait on the real clock.
- **Fuzzing:** a crasher stays as a regression seed under the package's `testdata/fuzz/<FuzzName>/`.
- **Network:** `go test` never leaves the machine. It skips the tests against brokers unless `MQTT_CLIENT_COMPOSE` is set.
- **Brokers:** a scenario in `internal/interop` runs against every broker, in each version that the broker speaks. The images in its `compose.yaml` are pinned by digest.
- **Browsers:** every test also runs in Node for js/wasm, except those that need a store on disk or an HTTP server. The unit tests in `websocket` replace the global `WebSocket` object with one of their own, so they do not run in parallel there. The `browser` scenario in `internal/interop` runs the other scenarios in Node against the brokers. A scenario sets `host` when a browser lacks something that it needs.
- **Bugs:** a test that exposes a bug stays in the suite. Fix the bug rather than weaken the test.

## Documentation

- [README.md](README.md) is for users of the module.
- [Design](docs/design.md) records the decisions behind each part. A change of behavior updates its section and the contents list in the same commit.
- [Conformance](docs/conformance.md) maps the requirements of both specifications to tests.
- [References](docs/references.md) and [Provenance](docs/provenance.md) gain a row for each new source.
- Markdown is never hard-wrapped, and headings capitalize every major word.

## Commit Messages

The project uses [Conventional Commits](https://www.conventionalcommits.org) with the Angular types:

```text
<type>(<scope>): <subject>

- <bullet point 1>
- <bullet point 2>
- <bullet point 3>
```

- **Types:** `feat`, `fix`, `docs`, `style`, `refactor`, `perf`, `test`, `build`, `ci`, `chore` and `revert`.
- **Scope** names the package the change lives in, such as `packet`. A change to the root package, or one across packages, has no scope.
- **Subject:** imperative, lower case, no trailing period.
- **Body:** up to 5 bullet points, most significant first, each imperative and starting with a capital letter. No prose body.
- Add a footer only for a breaking change or an issue reference.

## Pull Requests

- Open pull requests against `main`. Keep each one to a single change.
- The title uses the commit format.
- The body follows this layout:

  ```markdown
  This PR <brief 2-3 sentence description>

  ## Problem

  <prose>

  ## Solution

  <prose>

  ## Changes

  - <flat bullet>
  - <flat bullet>
  ```

- Every CI check must pass.

## Semantic Releases

Versions follow [Semantic Versioning](https://semver.org). Fixes go in patch releases and new API in minor releases. Only a breaking change takes a major release, and that holds in v0 too.

The core module and the `websocket` module have versions of their own. The tags of the core module look like `v0.1.0`, and those of the other one like `websocket/v0.1.0`. A change to one module does not need a release of the other.

From v2 on, the path of a module ends in the major version, as [Go's guide to major versions](https://go.dev/doc/modules/major-version) describes. Before tagging v2, change the path in the module's `go.mod` and in every import of the module.

Maintainers release from an up-to-date `main` with these tasks. `MODULE=websocket` selects the nested module.

| Task | Next version |
| --- | --- |
| `task tag:bump-patch` | `vX.Y.Z` |
| `task tag:bump-minor` | `vX.Y.0` |
| `task tag:bump-major` | `vX.0.0` |

Each finds the module's latest release tag on origin and asks before it tags the next version. Then it pushes the tag. It refuses to tag in these cases:

- The branch is not `main`.
- The tree has changes.
- `main` differs from origin's.
- The commit already has a release tag of the module.
- The version is v2 or higher, and the module path does not end in it.

The Release workflow checks the tag and runs every test, including those against brokers. Then it asks the Go module proxy and pkg.go.dev for the new version. It also publishes a GitHub release. The notes for the core module are its section of the changelog. Those for a nested module list the commits that changed its directory.

A published release locks its tag, so a mistake needs a new version. If a tag passed its tests but has no GitHub release, start the Release workflow by hand with that tag. It then skips the tests and only publishes the release.

On every push to `main` and for every release of the core module, the Update Changelog workflow opens a pull request with the changelog that git-cliff writes from the commits. The changelog has a section for each release of the core module. An entry with a scope, such as `websocket`, names it.

## AI-Assisted Contributions

AI tools are welcome, on the same terms as any other code:

- You review and understand every line you submit.
- You can explain what it does and why.
- It passes the gate and the review like any other change.

## License

By contributing, you agree that your contributions are licensed under the [Apache License 2.0](LICENSE).
