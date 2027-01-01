---
paths:
  - "**/*_test.go"
---
# Go tests
- Bound every hang guard by `testwait.Limit` (`internal/testwait/testwait.go:76`), or `testwait.ServerLimit` when waiting on whole-server transactions.
- Never check "still waits after N ms"; wait for the lock wait itself, as `waitForRow` does (`internal/store/pgwait_test.go:18`).
