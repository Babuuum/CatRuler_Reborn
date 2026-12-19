# Account billing evidence (CatRuler)

Revision `620fc1579fbd` adds an empty internal table. It has no billing migration seed, credentials, raw provider data, public API, generation or cron changes. The key is the full normalized Cloudflare account ID plus provider (private, never printed by these commands). The machine flag defaults to false. An operator dashboard observation is strictly separate; it cannot change the machine flag. Confirm only what the dashboard actually shows. Neither the observation nor even a fresh affirmative DB row authorizes dispatch: CatRuler has no implemented programmatic verifier that proves a hard zero-cost Workers AI account. The existing dispatch guard is unchanged.

An authorized operator can check the bound account using the explicit process environment (`DATABASE_URL` and `CLOUDFLARE_ACCOUNT_ID`; no dotenv loading):

```sh
python -m tools.provider_account_billing status --route cf_flux_klein
python -m tools.provider_account_billing record-dashboard-observation --status free
```

Use only against the reviewed database after inspecting and approving that environment and applying the migration. Allowlisted diagnostic route keys are `cf_flux_klein` and `cf_glm_flash`. Results are single redacted JSON objects. Status exit code 0 means the diagnostic ran, not that billing is approved. Consumers must read `dispatch_allowed` (currently always false); invalid-account and unavailable-DB diagnostics return 2. A later dashboard observation uses statement time from PostgreSQL; an older concurrent statement cannot overwrite a newer recorded observation.

Downgrade removes the evidence table and its data only. Do not downgrade against populated environments without approving that loss and taking a tested backup. Prefer leaving the additive table in place for an app-only rollback. Do not copy billing evidence or credentials between accounts.

## CatRuler one-day owner-attested trial (opt-in)

The daily runner alone can deliberately rely on the operator's fresh dashboard observation via
`sh deploy/catruler-daily/run-cron.sh --owner-confirmed-workers-free YYYY-MM-DD`.
This authorizes neither a schedule nor any account automatically. A separate
date-limited scheduler entry and the existing enable flag, fixed private target,
approved VK rights, hard account binding, and channel/model configuration are
needed. The launcher accepts Moscow 12:00/16:00/20:00 only (runner allows the
initial five-minute window, with a cutoff anchored to minute 14, no catch-up).

The observation must match the configured Cloudflare account, say `free`, and be
less than 24 hours old. Confirm on the dashboard before recording. This is
operational reliance on the owner's attestation, **not** automated evidence of
account tier or remaining quota. If the account is upgraded, the operator
changes their decision, or billing cannot be confirmed, immediately record
`paid` or `unknown` (thereby revoking this admission) and disable the trial
scheduler. Machine-paid evidence also blocks. The runner rechecks account evidence
at every request and before publishing; an update after a request has already
been sent cannot undo that request.

This mode uses only direct Cloudflare `cf_glm_flash` and `cf_flux_klein`, one
caption plus four frames per slot with no model fallback and no paid path.
Definitive limits, stale evidence, and unknown or failed outcomes stop the affected
slot. The owner-admission mode never retries inference transport, and an ambiguous
request still uses the existing durable protection. No catch-up or ready-gallery
fallback. The generic provider API and machine-proof diagnostic remain denial-only.
