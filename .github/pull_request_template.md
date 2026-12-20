## What changed and why

<!-- Describe the change and the reason for it. -->

## Linked issue

Closes #

## Checks

These are the checks CI runs, from [CONTRIBUTING.md](https://github.com/maltemindedal/stash/blob/main/CONTRIBUTING.md#verification-commands). I ran them before opening this PR:

- [ ] `.agents/skills/verify-stash/scripts/verify.sh all` exits 0, including the gate, required cases and loopback probes. List skips and any unverified platforms below.
- [ ] `gofmt -s -l .` prints nothing
- [ ] `go build -o /dev/null ./cmd/stash`
- [ ] `go vet ./...`
- [ ] `go test ./...`
- [ ] `golangci-lint run`
