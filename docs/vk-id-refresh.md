# Optional VK ID photo-token renewal

Disabled by default (`VK_ID_REFRESH_ENABLED=false`). The legacy operator flow
is unchanged; its `response_type=token` response cannot be upgraded to a
renewable grant. The owner must give initial consent; the enrollment CLI below exchanges its authorization code. Access to `photos` with renewable VK ID for the
existing app has not been verified. Do not enable cron on this basis.

The local importer below writes a Fernet-encrypted JSON
record under the service user's private directory (0700), file mode 0600, using
the same application encryption key. The record requires `kind` =
`vk_id_renewable_photos`, `channel_id` (UUID string), `group_id`, `user_id`,
`client_id` (positive decimal strings), registered HTTPS `redirect_uri`,
`device_id`, `access_token`, `refresh_token`, and integer UTC epoch
`expires_at`. Configure `VK_ID_REFRESH_FILE` distinct from the legacy file
and set `VK_ID_REFRESH_CLIENT_ID`, `VK_ID_REFRESH_REDIRECT_URI`, and
`VK_ID_REFRESH_USER_ID` to match. Do not place secrets in Git, chat or CLI
arguments.

The [official SDK refresh contract](https://github.com/VKCOM/vkid-web-sdk/blob/master/src/auth/auth.ts)
uses POST with the refresh token in the body and grant, app, redirect, device
and state as request parameters. The daily runner validates the VK user and
photo upload permission before handing a token to the generator. If rotation
cannot be confirmed, it fails closed and requires a newly authorized grant,
with no legacy fallback. A separate lock and atomic, durable invalidation
before the refresh request prevent repeating an uncertain rotation.

## Owner enrollment (preferred)

First configure a registered HTTPS callback with no query or fragment for the
VK ID app. Use a private, already approved callback endpoint suitable for this
authorization flow, not a third-party redirect. As the deployment user run
`python -m tools.vk_id_enroll`. Open the printed consent URL yourself; after
consent paste the complete configured callback URL with query into the hidden
prompt of the same process, never into chat.

The command uses PKCE S256 and one authorization-code exchange. It requires a
matching callback, state, configured VK user and a returned `photos` scope;
it then tests read-only photo upload permission before saving. It does not
upload photos, post or enable cron. If the app denies or strips `photos`, stop:
this app has not passed the VK gate. Do not retry the same authorization code.

## Local import

After obtaining a **fresh** official code-exchange result for the registered
app, run `python -m tools.vk_id_import` from the deployment directory as the
service user. In its hidden TTY prompt, paste a one-line JSON envelope with
`result` (the provider's unmodified token result), `issued_at` (integer UTC
epoch of the exchange), and the actual `client_id`, `redirect_uri`, and
`device_id` used for that exchange. Do not send the envelope anywhere else.
The command checks identity, scope, expiry and actual photo access before
saving, with no photo upload or wall operation. It refuses to overwrite an
existing file, including a failed rotation marker. Administrators must stop
the runner and deliberately move a stale file aside before reauthorization.
