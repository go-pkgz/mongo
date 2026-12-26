---
worth: maybe
where: writer.go:writeBuffer
added: 2026-12-26
---
# Records sent without a confirmation are stored more than once

`writeBuffer` treats every insert error that names no rejected record as a failed insert, so `Write` returns the error and
keeps the records. In two cases MongoDB has the records anyway. The next `Write`, `Flush` or `Close` sends them again, and
records without their own `_id` get new ones. A caller that stops at the first error is affected too, when it has a
deferred `Close`.

- **Write concern error.** MongoDB applies the batch but can't confirm it on enough replicas, for example with
  `w=majority` and a timeout during replication lag. The driver returns a `BulkWriteException` with a `WriteConcernError`
  and no `WriteErrors`. On a one-node replica set with `w=2`, 2 written records became 4 after `Close`.
- **Unacknowledged writes (`w=0`).** The driver sends the batch and returns `ErrUnacknowledgedWrite`. 2 written records
  became 4 after `Flush` and `Close`. This setup is rare, since every full batch makes `Write` return an error.

The open decision is what to do with a batch that was sent but not confirmed. Dropping it from the buffer avoids the
duplicates, but loses the records if the primary fails before they replicate. Sending it again is safe only when the
records have their own `_id`, and then the retry stops on a duplicate id error. Surfaced reviewing
https://github.com/go-pkgz/mongo/pull/18 and https://github.com/go-pkgz/mongo/pull/19.
