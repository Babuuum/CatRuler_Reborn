# Optional fixed Cloudflare egress

This opt-in relay preserves end-to-end TLS certificate validation and SNI for
`api.cloudflare.com`. SSH carries TCP bytes only. Fedora selects a DNS-resolved
global IPv4 whose route uses the configured tunnel, pins it for this process,
and checks the same route every two seconds. SSH terminates at a private Unix
socket; each outbound API TCP socket is kernel-bound to the tunnel using
`SO_BINDTODEVICE` before connect; failure to bind is fatal and no ordinary
socket or alternate destination is used. IPv6 answers are not candidates. Loss
of that route terminates SSH; each bounded restart repeats route validation.
The private runtime directory is mode 0700, socket 0600, and relay concurrency
is capped at eight. The kernel binding prevents off-tunnel traffic even between
route polls.

## Review and install manually

Do not enable these units during tests. Back up the current queue unit and hosts
file first. Stop the queue before changing its network namespace configuration.
Preflight the server with `ss -ltn`: ports 127.0.0.1:443 and 127.0.0.1:18443
must be free before socket activation and the reverse forward respectively.
Reject existing listeners of unknown ownership; do not kill them automatically.
Keep SSH GatewayPorts disabled and restrict this key's permitted remote listen
to 127.0.0.1:18443 on the server.

Seal guard.py into the release at
`/opt/catruler-queue/release/deploy/catruler-queue/egress/guard.py`; include it and
these units in the release manifest with SHA-256 digests. Verify the manifest
against the reviewed artifact before installation. All release ancestors and
files must be root-owned, non-symlink, and not writable by the service user.
Do not install an executable guard duplicate under /etc.

Create a root-owned 0644 `/etc/catruler-queue/egress/hosts`, preserving required
localhost entries and adding `127.0.0.1 api.cloudflare.com`. Protect all parent
directories from group/other writes and symlinks. The optional queue unit binds
this file read-only over /etc/hosts only inside the service. Never change global
DNS or global /etc/hosts. Install the two cloudflare relay units and the optional
queue unit after comparing it with the base unit; retain all base directives.
Run daemon-reload, start the socket and Fedora forward manually, then start the
queue. Its isolated preflight validates loopback-only resolution, TLS, redirects,
and the complete bounded public JSON response without credentials.

## Optional Fedora configuration

Install guard.py under a protected user configuration directory. Example
`forward.json` (replace placeholders locally; do not publish real credentials):

```json
{"ssh_config":"/ABSOLUTE/PROTECTED/ssh.conf","host":"relay","identity":"/ABSOLUTE/PROTECTED/key","known_hosts":"/ABSOLUTE/PROTECTED/known_hosts","tun_interface":"tun0"}
```

The narrow SSH config may contain Host, HostName, User, Port, IdentityFile and
HostKeyAlias only. Supply deployment-specific values locally. Config, key and
known_hosts must be regular files with protected ancestors; key must be owned
by the invoking user and mode 0600. Populate known_hosts from an independently
verified server fingerprint, never unverified ssh-keyscan output. Strict host
checking is mandatory. The user unit creates its private runtime directory under `%t` and requires
Linux support for unprivileged `SO_BINDTODEVICE`. It retries only failures, at most three starts
per five minutes, with ten seconds between attempts; it has no enable target.

Check route status with `ip -j link show dev tun0` and
`ip -4 -j route get SELECTED_IPV4`, using the actual selected DNS answer. The
route must be unicast through tun0. Check unit status and listeners without
printing configuration, keys or tokens. Public probe bytes remain TLS protected.

## Rollback

Stop the queue, stop the Fedora forward, stop both relay service and socket,
restore the backed-up base queue unit, daemon-reload, and start the queue only
when its original network path is ready. Remove the optional unit files and
service-only hosts file after removing their references. Keep the sealed release
and manifest available for audit. No schema or daily scheduling changes apply.
