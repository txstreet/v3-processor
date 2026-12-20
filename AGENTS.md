# processor contributor guide

Read README.md first. Scope changes to Go processor for live chain data, mempool reconciliation and statistics. Keep secrets, local data and credentials out of commits. Include tests and describe compatibility effects in the pull request. Never deploy from a test run.
Preserve canonical block membership and nonce ordering. Missing receipts are unknown. Test offline with go test -race ./... and go vet ./...
