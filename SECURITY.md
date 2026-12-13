# Security policy

## Reporting a vulnerability

Please don't open a public issue. Report it privately from the
[Security tab](https://github.com/Jason-Omondi/fleet-stream/security/advisories/new) with
**Report a vulnerability**. Include what an attacker can do, and the steps or a request that shows it.
The code owner replies in the advisory, and you're credited there once it's fixed.

Fixes are released on `main`.

## Automated checks

Every pull request runs CodeQL, dependency review, govulncheck and a CodeRabbit review, and GitHub scans
pushes for secrets. Dependabot keeps Go modules and GitHub Actions up to date, and govulncheck also runs
daily.
