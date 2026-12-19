# CatRuler: resume a four-photo gallery with Redis

Default off. To opt in for a controlled, single-host trial, set
`CATRULER_PROGRESS_REDIS_ENABLED=true` and configure `REDIS_URL` to a
dedicated/private Redis instance. Do not bind a public port. Use a persistent
volume, AOF, and a sized **noeviction** limit. Never share an untrusted Redis,
and retain the private owner-only state directory on disk across restarts.
Redis and the local state directory are independent. Redis never grants
authorization or overrides any free-only/provider check.

Redis keeps the prompt, caption, validated generated frame bytes (up to 10 MiB
per frame), encrypted VK attachment references, safe VK save rejection codes,
and the verified post URL for up to 48 hours. The key binds the owner, channel,
group and slot or approved gallery digest; ranked image candidates are scoped
separately until one complete gallery is ready. Image access keys inside VK
attachment references are encrypted. API tokens, signed temporary upload
URLs, and upload responses containing parameters are not cached or logged.

A failed temporary upload leaves that frame pending, while remaining frames
are processed. Run the same approved command again with the same files,
caption, target and state directory to resume pending frames, or rerun the
scheduled entrypoint within its existing allowed slot window. This does not
schedule automatic continuation outside the window. Already saved frames are
reused. The first durable per-frame marker immediately precedes
`photos.saveWallPhoto`; a rejection (such as VK code 100) or ambiguous save
leaves that frame blocked for review, not replayed. A job never publishes fewer
than four photos. Never manually remove a marker on the assumption a response
was lost; reconcile provider and local evidence first.

The durable per-gallery/slot wall marker precedes `wall.post` and survives
Redis expiry, service restart or timeout. Once present it blocks another wall
request; a verified published receipt can restore the Redis URL without a
provider call. A prior unclassified or legacy claim remains terminal. If a
previous job's Redis state is lost, the runner fails closed, rather than
blindly re-generating or publishing it. Keep Redis inaccessible outside the
trusted host/network: generated frame and caption data remain sensitive.

Offline checks: `pytest tests/test_vk_upload_retry.py tests/test_catruler_redis_progress.py`
and `pytest offline_tests/test_vk_gallery_once.py offline_tests/test_catruler_daily.py offline_tests/test_catruler_ranked_daily.py`.
Use a disposable private instance to verify AOF persistence and restart before
live rollout. Dry-run still makes no DB/Redis/VK calls.

A durable per-operation marker also precedes caption and frame generation.
If an individual cached result disappears after that attempt, CatRuler stops
with `generation_result_unresolved`, even if the rest of the cache survives.
It only continues work for frames not dispatched, or switches ranked routes
after a separately verified typed denial. It does not risk charging twice to
recover a missing body.

The two CatRuler CLI entry points emit the result as one JSON document on
stdout and lifecycle events as JSON on stderr during real runs. Dry-run
remains offline and quiet. Events include the opaque job GUID, one-based
frame number when applicable, stage, attempt, HTTP status and allowlisted
VK error codes/reasons. For VK code 100 the logger may identify `photo`,
`group_id` or another known parameter, but never includes its value, the raw
error message, request parameters, signed URLs, private photo IDs, content
or credentials. HTTP client request logging is suppressed.
