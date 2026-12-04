# Security

Report vulnerabilities privately to the maintainer instead of opening a public
issue. Include the affected revision, configuration, and a minimal reproduction.

## Scope

- The proxy validates request framing at the client and upstream boundaries.
- Upstream TLS certificate chains and server names must be verified (Task 5).
- Managed configuration is memory-only; diagnostics must not echo file
  contents, private keys, credentials, or request bodies.
- The admin listener is read-only and only accepts loopback binds; it has no
  authentication.
- The control socket (reload/shutdown) accepts loopback TCP or a unix socket,
  never a non-loopback address.
- Run packaged containers as a non-root user.
