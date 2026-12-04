# Contributing

## Branches

| Branch | Purpose | Accepts pull requests from |
|---|---|---|
| `develop` | Integration branch. Open pull requests here. | anyone, from any branch |
| `preprod` | Release candidate. | the code owner only: `develop`, or `main` to bring a hotfix back |
| `main` | Released code. | the code owner only: `preprod`, or `hotfix/*` for urgent fixes |

Pull requests into `preprod` or `main` from anyone else are closed automatically. Nobody pushes to any
branch of this repository directly. A pull request merges only when CI passes (Branch policy, Go,
Python, End to end) and the code owner has approved it. Reviews are requested from the code owner
automatically. After a `hotfix/*` merges into `main`, bring it back with pull requests from `main` into
`preprod` and `develop`.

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
