---
worth: later
where: server.go:Connect
added: 2026-12-25
---
# Connect keeps the client open when the ping fails

`Connect` calls `driver.Connect`, which starts background goroutines for the connection pool and the server monitoring,
and then pings. When the ping fails it returns an error and a nil client without calling `Disconnect`, so the goroutines
keep running and the caller has nothing to stop them with. A service that retries `Connect` while MongoDB is down, or
with a wrong password, leaves one more client behind on every try. When the server is reachable, the monitoring can also
keep its connections open.

The fix is a `Disconnect` in the ping error branch, plus a test. The context passed to `Connect` may already be done at
that point, so use a separate one with a short timeout. Surfaced reviewing https://github.com/go-pkgz/mongo/pull/13,
which changes the same lines, so do it after that PR is merged.
