---
worth: maybe
where: writer.go:writeBuffer
added: 2026-12-26
---
# Unacknowledged writes are stored more than once

With a client set to an unacknowledged write concern (`w=0`), the driver sends the batch and returns
`ErrUnacknowledgedWrite`. `writeBuffer` treats it like a failed insert, so `Write` returns an error and keeps the records
it has already sent. The next `Write`, `Flush` or `Close` sends them again, and records without their own `_id` get new
ones. A test wrote 2 records with a buffer of 2, then called `Flush` and `Close`, and MongoDB had 4.

A caller that stops at the first error is affected too, when it has a deferred `Close`. The setup is rare, since every
full batch makes `Write` return an error. The open decision is what `Write`, `Flush` and `Close` return for a batch that
was sent without a confirmation. The sent records have to leave the buffer either way. Surfaced reviewing
https://github.com/go-pkgz/mongo/pull/18.
