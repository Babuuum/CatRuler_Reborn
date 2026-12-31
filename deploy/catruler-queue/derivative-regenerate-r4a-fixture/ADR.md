# ADR: R4A archived canonical regeneration seal and one preparation claim

Status: proposed source-only; exact independent architecture/test review before
implementation. Parent `461202dac753a486f73c1847de23a7165075f9f7`, raw R3
1600 catalog rows SHA256
`721f9c09c269ad706637f00db44b874119cff8240de9918d36ffee5365822a70`.
No R3 synthetic stock ACL overlay, cancellation/TTL/historical arbitrary
catalog, live DB/host/credentials/network/provider/VK. No actual generation,
caption attempts, READY/send/Runtime activation. R4B/C are separate gates.

## Archived source and current authority

Only the exact archived-known canonical stock v2 recipe contract is supported.
The archive is d5827590af9de6434fee1e71c93ef155205b175a tree
ec240f2208d348a98e35496c8207ef85c46d3500; its unchanged generation_adapter,
catruler_daily, catruler_prompts and provider routes are pinned by exact SHA256
in the fixture/source wrapper. The protected original RuntimeSpec, rather
than an arbitrary stored hash, identifies the archive source/tree. The old
installed OCI remains exact trusted synthetic descriptor metadata; no actual
historical image or credential proof is inferred. Owner app verifies archived
Moscow `YYYYMMDD-H` slot via old due time, canonical `Recipe.from_due(account,
due, caption_version=2)`, exact 5 ordinal records. Original prompts are exact
UTF-8 bytes from archived canonical image/ordinal0 caption-v2 prompt, ≤16KiB
per row. Old image vector is `random.Random(int.from_bytes(
sha256(b'catruler:image:'+slot.encode())[:8],'big')).sample(range(1,2147483648),4)`;
stock tuple recipe SHA256 uses compact JSON without ASCII escapes:
`[domain,account,slot,item_prompt,[kind,route,model,old_seed],ordinal]`,
ordinal0 domain `catruler-workers-free-caption-v2`, image domain
`catruler-workers-free-v1`; seed null only caption. All old records ready and
owner identical, ordinal0 route `cf_glm_flash/@cf/zai-org/glm-4.7-flash`,
ordinal1–4 `cf_flux_klein/@cf/black-forest-labs/flux-2-klein-4b`.

Source must have existing positive `vk_identity_confirmed` with exact source
plan/occurrence/invocation/post/group/policy/tree/content_status; content
`unverified` is permitted for regeneration, never old material reuse. Old
caption rank0 direct or complete rank0→rank1 or rank0→rank1→rank2 fallback
ordered terminal past attempts, one last winner, same original recipe/profile/claim-owner and
immutable rank/provider/account/model/timestamps (rank0 Cloudflare GLM,
rank1 GigaChat-2, rank2 OpenRouter GLM-5.3 free). The profile hash is a historical
record, not validation of past credentials. Missing/partial/noncanonical rows,
prompt/seed/fingerprint/source/owner mismatch or nonterminal history HOLD.
Compute exact phase1 `source_recipe_sha` from metadata only, identical SQL
canonical JSONB shape for five record descriptors and caption attempt
metadata, not original caption/frames/generation payload. R4A separately
verifies metadata-only source identity, recipe, complete roster and pristine
destination; no dependency on original `reuse_source_current_v2` or source
material availability. D2 old materialization is unchanged. No TTL compatibility
claimed; actual preTTL guards may forbid physically erasing old payloads.

Current exact trusted owner authority supplies original and final destination
RuntimeSpec plus matching original D2 approval and a typed independent
`RegenerationPolicyApprovalV4` adjunct. D2 approval remains fresh and
un-redated (≤5 min); adjunct observation/expiry must lie within that approval
window, seal before prepare_at. The adjunct binds distinct approval id, exact
request/D2 approval, final destination plan/hash/occurrence/owner/channel/
target/group/account, source plan/occurrence/invocation/recipe digest, all five
prompt hashes, new seed vector and direct-free policy/recipe digest. No caller
boolean/hash/old profile, credentials or claim owner as authority. It is an
independently trusted fixture-owner callback, not a public API, and cannot
change the already-approved destination or authorize new account/model/paid
route. All type/value comparisons exact. At claim the sealed scope is binding;
current finite DeploymentProof-until restriction ≤5min only narrows time,
not authority or owner reapproval.

Current policy exact direct Cloudflare same generation account only:
`["cloudflare-direct-free-v4",account,["text","cf_glm_flash","@cf/zai-org/glm-4.7-flash"],
["image","cf_flux_klein","@cf/black-forest-labs/flux-2-klein-4b"],"no_fallback",2147483647]`.
All five original prompts retained privately in canonical ordinal order.
No historical provider account/credential reuse, fallback, model substitution
or new network authority. Metadata-only worker reports never include raw
prompt, source/credential bytes or provider result. Worker cannot SELECT or
write either private scope/witness relation. R4B needs separate recheck and
private exact egress contract; R4A does not return prompt bytes to worker.

## Deterministic new seed version 4

For ordinals 1..4 sequential, for counters 0..31 **inclusive**:

```
message = b"catruler-derivative-regenerate-seed-v4\x00" \
          + destination_occurrence.bytes \
          + bytes.fromhex(source_recipe_sha) \
          + bytes([ordinal]) + counter.to_bytes(2,"big")
candidate = 1 + int.from_bytes(SHA256(message),"big") % 2147483647
```

First candidate not in the set of all four old seeds and already chosen new
seeds, else bounded exhaustion HOLD. Every seed exact integer (not bool),
1..2147483647, four distinct, disjoint old. No global uniqueness or claim of
visual difference. Owner and DB independently recompute; SQL uses `uuid_send`,
raw recipe digest, byte ordinal/counter, `sha256` and bytewise modular reduction
(accumulator bigint below 2^31*256), not a caller hash/seed authority.
Independent fixed vectors:

- UUID `00000000-0000-0000-0000-000000000001`, source recipe `00`×32,
  old `(1,2,3,4)` → `(1505150876,1092633958,1011160567,282614573)`.
- Same UUID/digest, old `(1505150876,679313089,2,3)` forces first two
  ordinal1 collisions, counter2 → `(799857382,1092633958,1011160567,282614573)`.
- UUID `12345678-1234-5678-9abc-123456789abc`, digest `ab`×32,
  old `(1,2,3,4)` → `(866261263,1537787445,1447526478,1853593469)`.
- Same UUID/digest, old `(866261263,1053591438,2,3)` forces counter2 →
  `(500620361,1537787445,1447526478,1853593469)`.
- Pure bounded candidate selector repeated forbidden values exhausts exactly
  32 and HOLD; no configurable digest/candidate override in the seal/DB.

New immutable recipe digest: SHA256 of compact UTF-8 JSON array, Unicode
unescaped and `separators=(",",":")`, exact positional fields:

```
["catruler-derivative-regeneration-recipe-v4",4,
 source_recipe_sha,source_plan_hash,str(source_occurrence),old_moscow_slot,
 [prompt_sha0,prompt_sha1,prompt_sha2,prompt_sha3,prompt_sha4],
 current_policy_array,[seed1,seed2,seed3,seed4],str(destination_occurrence),
 destination_plan_hash]
```

Every string in that digest is strictly structured ASCII (fixed tags/routes,
canonical UUID, lower hex SHA, canonical slot, exact generation account hex),
no embedded commas/spaces or control characters; SQL `jsonb_build_array`
serialization separator normalization `replace(..., ', ', ',')` is identical
for this constrained array only. No raw prompt in digest (exact prompt sha
binds stored old bytes). Adjunct commitment is separate compact canonical JSON
array binding all above typed scope/approval/source/dest values and typed
observed/expires timestamps (ISO8601 UTC, microseconds mandatory), exact owner
callback verifies it; DB immutable scope digest additionally binds its
observation, source metadata fingerprint, roster and generated scope id.
No self-reference: D2 approval digest precedes request digest/final plan;
R4 adjunct binds exact already-computed final plan and new recipe digest.

## SQL admission and claim

New private immutable `regeneration_scope_v4`,
`regeneration_claim_witness_v4`. Owner seal exact metadata/provenance/current
account/model plus pristine D2 regen admission only. Unique request/approval/
occurrence/slot, cannot coexist with R1 reuse scope/witness. Narrow worker
claim and read-only current verify/reconcile under exact synthetic role/
endpoint/catalog; no generic queue/provider/admin/Runtime. Lock order target
→current free policy→sorted complete historical appointments/arms→exact
source ordinal/rank metadata rows (no payload select)→destination/arm→strict
DB UTC-day account quota. Single actual prep debit and same-tx immutable
witness/event + pending→preparing owner/lease/epoch/group/attempts=1,
prepare_started=false. Lease `min(now+150s,due,deadline,current_until)`; actual
DB clock and finite ≤5 min restriction validated before/after budget debit;
contender/expiry/fault/unknown outcome fails closed. No auto-retry/refund/
reclaim, current exact proof only. Exact immutable witness and deferred final
state/census, no generation/caption/provider/VK/diagnostic rows. At actual
expired deadline+lease exact claimed-unstarted state-only stock sweep fate
missed is a no-op (stock unrelated succeeds); exact expiry defers. Any other
mutation raises, no child evidence/wire/read raw prompt. R1/R2/R3 previous
catalog versions reject R4 variant explicitly; serving active R3 on R4 or any
composition requires separately reviewed next slice.

## Planned independent fixture

Use existing rootless local PG16.13 exact private socket and network-none
harness with immutable image/resource/cleanup gates. Independently capture
exact raw R3 baseline→R4A migration; only new private objects/reviewed existing
appointment guard replacement, unsupported/reapply/DDL-lock/fault rollback,
old object and row parity. Catalog-only first capture if needed to pin exact
new variant; no code learning arbitrary catalogs. Actual synthetic fixture
creates canonical archived direct rank0 and fallback rank2 histories with
existing stock generation/caption/identity recording guards (no external
provider), independent fingerprint/seed oracle, exact current owner adjunct,
actual distinct worker claims/UTC quota/fault/concurrency/unknown ACK/lease
and real elapsed mixed expiry. Fixture-only exact namespace USAGE grant for
concurrent workers, preserve complete catalog Counter after revoke (no raw
NULL ACL normalization issue expected because existing namespace ACL explicit).
No actual source data or providers; no PG run until peer exact final review and
root authorization. A01–A06 acceptance per independent TEST-01; R4B/C deferred.
