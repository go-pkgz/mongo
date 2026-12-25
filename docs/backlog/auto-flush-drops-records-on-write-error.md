---
worth: maybe
where: writer.go:flush
added: 2026-12-25
---
# Auto-flush drops the records when its write fails

`flush` empties the buffer after an error too. When an auto-flush fails because MongoDB is unreachable, the writer only
logs `[WARN] flush failed` and drops the records that `Write` had accepted. The next `Close` finds an empty buffer and
returns no error, so the caller never learns about the loss. A manual `Flush` drops the records as well, but there the
caller gets the error.

Keeping the records after a failed timer write would let the next tick or `Close` try again. The open decision is how far
the buffer may grow during a long outage, and what happens when it reaches that size. Surfaced reviewing
https://github.com/go-pkgz/mongo/pull/14.
