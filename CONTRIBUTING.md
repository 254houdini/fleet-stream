# Contributing

## Branches

| Branch | Purpose | Accepts pull requests from |
|---|---|---|
| `develop` | Integration branch. Open pull requests here. | anyone: contributors from a branch here, everyone else from a fork |
| `preprod` | Release candidate. | the code owner only: `develop`, or `main` to bring a hotfix back |
| `main` | Released code. | the code owner only: `preprod`, or `hotfix/*` for urgent fixes |

Pull requests into `preprod` or `main` from anyone else are closed automatically. Nobody pushes to `develop`,
`preprod` or `main` directly: contributors push their own branches to this repository, and everyone else
works from a fork. A pull request merges only when CI passes (Branch policy, Go, Python, End to end,
Coverage, Dependency review, CodeQL and CodeRabbit), every review thread is resolved, and the code owner has
approved it; only the code owner merges. Reviews are requested from the code owner automatically. After a
`hotfix/*` merges into `main`, bring it back with pull requests from `main` into `preprod` and `develop`.

## Reviews

[CodeRabbit](https://coderabbit.ai) reviews each pull request into `develop` and `main`. Fix what it finds,
or reply to say why not, then resolve the thread. Mention `@coderabbitai` in a comment to ask it something;
if no review appears, comment `@coderabbitai review`. Its comments don't replace the code owner's approval.
To report a vulnerability, see [SECURITY.md](SECURITY.md).

## Test coverage

The lines a pull request adds must be at least 80% covered by tests. That counts `internal/`, as run by
the unit, integration and end-to-end tests, and the simulator; `cmd/*/main.go` is only wiring and isn't
counted. The Coverage check's summary lists each changed file: ☀️ 90% or more, 👍 80–89%, 👎 below 80%.
To check unit-test coverage before pushing, run the commands at the top of
[scripts/new_code_coverage.py](scripts/new_code_coverage.py).

## Making a change

1. Fork the repository and create a branch named after the change:
   `fix/outbox-retry`, `feat/geofence-holes`.
2. Set up and run the stack as described in the [README](README.md#running-it).
3. Before opening a pull request, run:

   ```sh
   gofmt -l . && go vet ./... && go test ./...
   cd simulator && python3 -m unittest && cd ..
   scripts/e2e.sh        # with the stack running
   ```

4. Open the pull request against `develop` and fill in the template.

## Code

- `cmd/<service>` only reads configuration and wires dependencies; behaviour lives in `internal/`.
- Reuse what exists: `internal/service` (logging, HTTP serving), `internal/connect` (Postgres, Redis,
  Kafka), `internal/env` (configuration), `internal/live` (Redis keys and messages).
- Keep packages small and dependencies pointing inward: services depend on the domain packages
  (`ping`, `vstate`, `geofence`), never the reverse.
- Comments say why, briefly. Names and tests say what.
- New behaviour comes with tests. A change to the ping schema updates `internal/ping/testdata` and the
  simulator's contract test together.
- A decision others will need to understand later gets an ADR in `docs/adr/`.

## Commit messages

Use [Conventional Commits](https://www.conventionalcommits.org/): `feat: …`, `fix: …`, `docs: …`,
`refactor: …`, `test: …`, `ci: …`, `chore: …`.
