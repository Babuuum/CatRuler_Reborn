# Experimental daily CatRuler pipeline

One post contains four separate cat images and one Russian caption. The prompt
generator picks one role and style per slot from the first CatRuler. The
exact same prompt is sent first to the caption model, then to each of the
four image requests. The caption is not fed back into the image requests. A
repeated or invalid image still stops the slot without publication.
Cloudflare [Klein](https://developers.cloudflare.com/changelog/post/2026-01-15-flux-2-klein-4b-workers-ai/)
and [Schnell](https://developers.cloudflare.com/workers-ai/models/flux-1-schnell/)
receive four distinct deterministic seeds as separate request fields
(multipart and JSON respectively). The prompt string itself is unchanged.
Other routes do not receive an undocumented seed and may return cached
duplicates; the slot is then stopped. The byte-level check does not promise
perceptually different compositions. The operator
chooses an image model and a text model; there is no fallback to a paid or
different model. Both models must be enabled in the DB and allowed by existing
free-only policy. The job is for one operator-owned channel in Reborn.

- `python -m tools.vk_daily --dry-run` previews the one shared prompt and planned image count without network,
  database, credentials, or posting.
- Use the user-crontab template `deploy/catruler-daily/crontab.example`, **not
  installed or active**. The line uses a one-minute cron tick so it works
  without assuming the cron daemon supports `CRON_TZ` or runs in Moscow time.
  The shell wrapper reads Europe/Moscow time and starts Python only at 12:00,
  16:00, and 20:00. Adjust the checkout path, ensure it has its own `.venv`,
  and keep the state directory persistent and private (not /tmp and not Git).
  Missed slots are not caught up. Do not copy the example to /etc/crontab.
- Settings `CATRULER_DAILY_OWNER_ID`, `CATRULER_DAILY_CHANNEL_ID`, and
  `CATRULER_DAILY_GROUP_ID` must match one active VK channel in the database.
  Set `CATRULER_DAILY_STATE_DIR`. The CatRuler-only defaults are image
  `cf_flux_klein` and caption `cf_glm_flash` unless explicitly overridden
  by environment settings or a non-empty channel priority list for that type.
  An existing empty `CATRULER_DAILY_TEXT_MODEL` override remains empty; remove
  it or set the intended model. The availability and free-only checks still
  apply. [Caption preferences](catruler-model-priority.md) do not install a fallback.
  The app uses that channel's community key for
  the wall and the encrypted user grant from [VK photo authorization](vk-photo-authorization.md)
  for photos. A missing or expiring photo grant blocks generation as well as posting.
- A claimed slot is never automatically retried, even after a crash. A VK
  request with unknown outcome needs manual reconciliation; do not remove a
  slot marker while the result is unknown. Upload failures can leave
  unattached media; no automatic deletion is performed.

Do not enable the live cron entry until automatic renewal with the required
`photos` permissions has been proven for this app. The confirmed
`response_type=token` flow returns only a short-lived access token and has no
refresh-token contract. No automatic replay of browser logins, passwords,
cookies, or confirmations is implemented. The separate
[VK ID refresh implementation](vk-id-refresh.md) is opt-in and has only
offline verification so far: this application's refreshable `photos`
capability still needs independent confirmation before live scheduling.
