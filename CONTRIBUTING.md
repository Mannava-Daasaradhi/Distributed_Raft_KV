# Contributing

Thanks for your interest. This is primarily a learning/portfolio implementation
of Raft, but issues and PRs that improve correctness, clarity, or test coverage
are welcome.

## Development

```bash
make build      # compile binaries into ./bin
make test       # run the test suite
make race       # run tests under the race detector (do this before pushing)
make vet fmt    # static checks + formatting
make cover      # coverage report
```

## Before opening a PR

- `gofmt` clean (`make fmt` then commit).
- `go vet ./...` passes.
- `go test -race ./...` passes.
- New behaviour comes with a test. Bugs in the consensus layer especially —
  add a failing test first, then fix.

## Commit style

Conventional-ish prefixes (`feat:`, `fix:`, `docs:`, `test:`, `refactor:`),
imperative mood, explain *why* in the body when it isn't obvious.

## Scope

See the "Limitations & non-goals" section of the README before proposing large
features (e.g. cluster membership changes) — some are intentionally out of scope.
