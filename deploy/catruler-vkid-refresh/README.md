# VK ID photos token rotation, separate from publication

This job performs at most one VK ID refresh exchange when the enrolled grant
has **15 minutes or less** remaining. It does not publish, generate, upload,
request photo-upload addresses, or schedule posts. A registered callback is
required for initial owner consent; rotation only sends the same redirect value
to the fixed outbound `https://id.vk.ru/oauth2/auth` endpoint. The callback
listener or tunnel need not be running for refresh.

Do **not** enable the timer until the owner has authorized the exact VK ID app
and account and enrollment confirms a renewable response with `photos` scope
and verified photo rights for that channel. An access-only legacy OAuth photo
grant is not renewable. A provider response missing `photos` is not fixed by
setting an environment variable or changing OAuth scope checks.

## Independent installation

1. Put reviewed project source (read-only to the service user, no `.env`) at
   `/opt/catruler-vkid-refresh/source`, and its existing locked dependencies
   with Python 3.13 or project-supported later in
   `/opt/catruler-vkid-refresh/venv`. The interpreter must be executable by the
   local service user. The reviewed launcher need not share Redis, the
   scheduler, a TG token, or any database credential.
2. Install both supplied template units into `/etc/systemd/system`. Use a
   dedicated, non-root local service user. Create the private owner-controlled
   real enrollment destination `/var/lib/catruler-vkid-refresh/USER/` (owned
   by that user, mode 0700) and a separate, root-owned mode-0600
   `/etc/catruler-vkid-refresh/USER.env`. Set only the exact existing values:
   `ENCRYPTION_KEY`, `VK_ID_REFRESH_FILE` (absolute file in this directory),
   `VK_PHOTO_AUTH_FILE` (absolute, **different** legacy path; never opened),
   `VK_ID_REFRESH_CLIENT_ID`, `VK_ID_REFRESH_REDIRECT_URI`,
   `VK_ID_REFRESH_USER_ID`, `CATRULER_DAILY_CHANNEL_ID`, and
   `CATRULER_DAILY_GROUP_ID`. Leave `VK_ID_STANDALONE_REFRESH_ENABLED=false`
   while preparing (default; independent of publication). Only set it to
   `true` after the renewable grant and installation are authorized. Never
   use the token value as an argument or env
   value. Only a legitimately enrolled, bound, encrypted file is compatible.
   A Docker-bound existing pilot may want a separately reviewed runtime
   wrapper instead; do not move/overwrite its existing grant or day timers to
   make this example fit.
3. For an authorized installation verify effective user, private file/path,
   executable, isolated dependency bundle and outbound least-privilege
   access to VK ID over HTTPS. Run `systemd-analyze verify` for the installed
   templates and `sudo systemctl daemon-reload`. Only after the renewable
   grant and safety checks pass, authorize
   `sudo systemctl enable --now catruler-vkid-refresh@USER.timer`. Check
   `systemctl list-timers` and the unit's journal. There is deliberately no
   `Persistent=true` or startup catch-up; the next live five-minute grid
   check is sufficient while the machine is online.

## Status and reauthorization

The command prints a single allowlisted status to the journal. Ordinary
`disabled`, `not_enrolled`, `not_due`, `already_running` and `rotated` exit zero;
`invalid_configuration_or_grant` and `reauthorization_required` exit 1.
The latter is an operator action, not an instruction to retry. The encrypted
grant is replaced durably by a reauthorization marker **before** dispatching
one exchange, so a timeout, lost response or crashed writer cannot replay the
one-time refresh token. A valid reply must match the expected user, return
`photos`, the exchange state and a fresh bearer/refresh pair with usable
expiry. Rotation stores the new pair atomically; it does not claim that VK
photo-upload rights are currently working. Existing publication code still
validates them at point of use.

If marked for reauthorization, disable this independent timer and use the
sanctioned owner consent flow with the correct app and scope. Preserve the
marker until an operator deliberately approves resetting the bound
renewable grant. Do not copy a legacy token into the renewable path or try to
bypass VK permissions. No part of this procedure changes legacy cron or the
readiness of scheduled publications.
