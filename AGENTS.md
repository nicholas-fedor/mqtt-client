# AGENTS.md

Instructions for coding agents in this repository.

## Project

mqtt-client is an MQTT 5.0 and 3.1.1 client library for Go. Its root package is named `mqtt`. [CONTRIBUTING.md](CONTRIBUTING.md) holds the setup, the gate, the client rules, the code style and the test layout. Read it before you change anything. Everything in it applies to you.

## Workflow

- Never commit, push, tag or rewrite history without the maintainer's approval for that action. Approval of one commit does not extend to the next.
- `main` accepts changes only through pull requests, which are squash merged.
- While you work, run the tests and lint of the packages you touch, such as `go test -race -count=1 ./packet/...` and `golangci-lint run --config build/golangci-lint/golangci-lint.yaml ./packet/...`.
- Run `task check` before a change that reaches the Taskfile, the lint config, a `go.mod` file or packages across the tree.
- `issues.fix` is on, so golangci-lint can rewrite code. Review `git diff` after every lint run.
- Read the specification before you write protocol code. Quote a requirement by its number, never from memory.
- Check how a broker or another client behaves in its source code or by running it.

## Client Rules

The [Client Rules](CONTRIBUTING.md#client-rules) are the ones a change most often breaks. Check every change against each of them before you present it. Then check the [Tests](CONTRIBUTING.md#tests) and [Documentation](CONTRIBUTING.md#documentation) rules.

## Writing

These rules cover code comments, docs, commit messages and pull requests. The [Code Style](CONTRIBUTING.md#code-style) and [Documentation](CONTRIBUTING.md#documentation) rules apply too.

- No em dashes. No semicolons joining clauses. No chains of three or more clauses joined by commas. Write short sentences or a list.
- A colon only introduces a list.
- Doc comments hold no status, plans or test notes.
