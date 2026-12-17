# Optional VK ID photo-token renewal

Disabled by default (`VK_ID_REFRESH_ENABLED=false`). The legacy operator flow
is unchanged; its `response_type=token` response cannot be upgraded to a
renewable grant. This code does not perform authorization-code exchange or
obtain initial consent. Access to `photos` with renewable VK ID for the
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
