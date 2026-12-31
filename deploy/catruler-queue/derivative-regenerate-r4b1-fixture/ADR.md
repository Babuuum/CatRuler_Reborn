# R4B1: durable synthetic regeneration preparation protocol (no provider)

Exact local parent `3d801add13ad2b3dc87d0d77ad18651fbb8bd535`, tree
`0cd560aa26011d77798b49576ca4519afd1791fb`, raw R4A pre-TTL catalog
1751 `7cc877fa6cc9503ce433869618c6f810b9a9354c69c394619cc54036a54fe2a9`.
No R3 stock ACL, live, TTL/cancellation/other historical composition.
`r4b1` explicit version selector in R4A owner seal/claim chooses independently
reviewed exact raw/worker manifest; version is not authority, default R4A
rejects B1. Fresh B1 scope/claim in B1 composition; no active lease migration,
no adoption of old attempts. Archive source pins/recipe algorithm unchanged.
B1 is DB protocol + fixture-only ordinal0 fence, no actual handler, wire,
provider, billing, credential, payload/parser, READY, VK or Runtime activation.
B2 actual policy/free/billing/deployment proof and scoped MockTransport
preparation is separate; fresh B2 scope/claim/occurrence and exact version,
never revive existing B1 attempt/nonce/reservations/fence. R4C send later.

## Exact commitment domains (v4)

SHA256 compact UTF-8 canonical JSON, `ensure_ascii=False,separators=(',',':')`
with exact positional array fields:

```
['catruler-derivative-regeneration-item-v4',4,new_recipe_sha,
 str(destination_occurrence),destination_plan_hash,ordinal,
 old_prompt_sha[ordinal],account,[kind,route,model,seed_or_None]]
['catruler-derivative-regeneration-direct-caption-v4',4,new_recipe_sha,
 str(destination_occurrence),destination_plan_hash,0,account,'cloudflare',
 'cf_glm_flash','@cf/zai-org/glm-4.7-flash','no_fallback']
```

Ordinal0 kind text / direct Cloudflare GLM route and model, seed null;
ordinals1–4 image / `cf_flux_klein` / `@cf/black-forest-labs/flux-2-klein-4b`
/ new_seeds[ordinal−1] exact positive bounded R4A derived vector. No old profile
hash or credentials reused. SQL compact JSONB separator normalization is
valid only for these fixed ASCII descriptors; no raw prompt in digest. Actual
planned rows contain server-owned exact old prompt bytes freshly bound to new
recipe/seed, worker does not receive raw prompt. Independent literal oracle and
stored rows tested; no caller hash/seed/route/model/profile as authority.

## Separate committed stages

1. Exact R4A claim already debited once. The B1 private claim wrapper calls
   exact R4A claim with `catalog_version='r4b1'`; only a known committed ACK
   mints a process-local identity-registered one-shot claim capability tied to
   the exact worker engine/returned immutable ticket. Generic R4A or exact
   read-only/reconciled ticket is not a capability; no conversion or mint.
   Capabilities cannot be copied, serialized or publicly constructed;
   consumption removes identity registration synchronously before first await,
   including known rollback/error/timeout/cancel/lost ACK. All existing trusted scope/target/
roster/source/epoch/lease/UTC predicates remain. B1 only synthetic typed
current deployment/free/billing-until timestamp restrictions, finite actual
DB now<until≤now+5min and min of immutable claim lease/due/deadline and each
stored stage bound. No timestamp is actual authority or provider/billing proof;
B2 independently validates real policy types and evidence. No extra quota debit.
2. Reserve a start transaction's xid8/PID/self backend_start before any
row/target/material locks. Separate creator transaction immutable unique
`regeneration_prepare_attempt_v4` reads prior committed scope+claim and exact
unlocked target/roster/source/child metadata (no old payload), no target/row
/advisory locks. Fresh actual DB clock after shape; preexisting drift HOLD
without attempt, concurrent drift after unlocked read can burn only its own
fence and locked start rechecks HOLD. Require distinct creator PID/xid, canonical positive
prior xid within 2^31 half-range and finite start; asserted identity merely
restricts. Mismatched or inactive identity can burn its own exact fence, never
start. Return private random nonce once creation commits known ACK, persist
only SHA256(uuid_send(nonce)); no nonce readback/reissue/log/repr. Attempt
creator may know it only on successful committed reply; no automatic retry.
3. Original reserved transaction exact self PID, xid8 and backend_start,
nonce hash, scope/claim/attempt and current restrictions, locks target→current
free policy→sorted historical roster/arms→source five metadata ordinals/caption
ranks→destination/arm; no old source payload read. Recheck exact unstarted
claim, then immutable `regeneration_start_witness_v4` + exact state-only
prepare_started=true + event + precisely 5 planned generation_item rows, no
payload/charge/caption attempt. Same-tx witness guard and deferred final
exact shape/time at actual constraint evaluation. Early SET CONSTRAINTS ALL
IMMEDIATE before start fails; normal elapsed before commit fails, both rollback
all start rows/event/state while durable attempt+original debit remain.
Arbitrary authorized SQL forcing constraints after successful shape then
waiting is outside strict commit wall-clock claim; trusted wrapper commits
promptly. Lost ACK/restart or known rollback = no restart or nonce recovery.
Known start ACK process-local identity-registered one-shot capability required
for local reserve. It is consumed before first valid ordinal0 operation and
any await; read-only report cannot mint it.
4. New separate actual ordinal0 reservation transaction under same locks and
current exact stage. New immutable `regeneration_reservation_v4` binds exact
scope/claim/attempt/start and recipe/profile hash, actual reservation stamp/day,
lease and current restrictions, same-tx exact item planned→reserved and rank0
caption_attempt reserved/atomic_rank0 true, exact direct route/account/model,
no handler flag, result, payload, charge, fallback or provider callback. Four
image ordinals remain planned; ordinal1–4 require prior READY prefix which B1
cannot produce, so HOLD. No artificially ready rows. Known commit returns new
private reservation nonce once, persist hash only, no readback/reissue.
Reservation depends on previously committed start witness (not same xid),
exact attempt nonce and known local one-shot start capability. Known reservation
ACK alone mints an identity-registered one-shot fence capability, consumed
before first valid fence await. Deferred actual final
shape/time/unchanged actual UTC reservation day, fault/known rollback/lost ACK
no successor or return capability. Fence must match actual reservation UTC day
and fresh bound at evaluation; no day crossing/redetermination.
5. New separate immutable `regeneration_dispatch_admission_v4` unique exact
ordinal0 reservation, exact both nonces/current bound and prior committed
start+reservation shape. State `fixture_only_fenced`, **not** actual possible
wire, handler entered, external effect or execution permission. Returns typed
non-executable known ACK only; no consumer/provider/transport exists, no
capability on readback/unknown. No stage can store output, mark READY or dispatch.
6. Read-only bounded metadata receipt reports stage only (or drift HOLD),
exact scoped immutable digests/ordinals/counts, no raw prompt/nonce/token/bytes.
Never mints capability, retries or refunds. DIRECT already-authorized synthetic
SQL retaining nonce can reissue reservation/fence after complete transaction
rollback (no durable row); B1 does not claim hostile-worker rollback replay
denial. Trusted local wrapper irrevocably burns capability on first valid
attempt; committed duplicate stages denied by exact immutable DB witness; no
provider consumer or wire authority. B2 actual leaf requires independently
verified committed unique effect gate plus process-local one-shot ticket
consumed before mock transport. Private tables default deny, only
narrow worker EXECUTE reviewed named functions; exact existing synthetic
worker role/database, no new broad table/schema/role rights. Fixture-only
schema USAGE and exact raw Counter restored. Generic app/admin/VK/CLI/runtime
still deny derivative transitions; trusted DBA/previously authorized raw SQL
can cause detectable drift but not considered hostile isolation guarantee.
Appointment guard may only allow exact pending→preparing R4A witness as before,
B1 exact prepare_started same-tx witness, and exact elapsed state-only no-op
on actual stock sweep/expiry selector: actual DB clock at OLD.deadline OR
OLD.lease_until, exact OLD.preparing/prepare_started=true, fixture_checkpoint
NULL/one attempt and recognized immutable B1 start witness/attempt/appointment,
NEW differs only state=prep_unknown. Before either boundary raise. This
state-only no-op is also safe under raw child drift with recognized exact
appointment/witness to prevent unrelated stock batch rollback; such drift
reports HOLD and never authorizes advance. No terminal transition/event/audit
or receipt.
No lease extension, redispatch, reset, retry, refund, grant or generation.

## Planned independent tests C01–C07

Catalog-only capture prior to full functional fixture: exact raw R4A lineage,
only scoped new private objects/reviewed appointment guard replacement, no old
rows/ACL/body changes, unsupported/reapply/DDL-lock/fault atomic rollback,
sole schema USAGE overlay exact current capture/revoke Counter, owned cleanup.
Full isolated fixture: canonical archived rank0/1/2 source via previous actual
R4A fixture, fresh B1 seals and scoped claims under exact manifest; invalid
scope/time/role, distinct concurrent attempts, exact start identity+nonce,
known/lost ACK and no nonce readback/new xid/backend replay; source/target lock
not held precreator; actual start early immediate/real expiry rollback, all five
planned rows exact independent vector; ordinal0 actual reservation, wrong
ordinal/route/account/seed/recipe/profile/prefix and atomic/deferred fault,
unique fixture-only fence/known-lost ACK; private ACL SQLSTATE42501, generic
runtime/admin/VK/stock guard denial, stock mixed expiry actual real clock,
report drift/no raw secrets and no callbacks/charges/outputs, one original prep
debit per successful claim and final old history/raw catalog exact parity.
Exact independent review and root authorization before any owned synthetic PG.
