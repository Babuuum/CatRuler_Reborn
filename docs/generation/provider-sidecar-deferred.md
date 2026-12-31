# Deferred provider observation sidecar

The original experiment remains preserved as Git commit
`856b3eaa4878dac16f5d697b79ea2857ab00adef`, tree
`854d0a148b16ecf9636f3b11aee8d867196f65dc`. Its source is not discarded.
The following inactive paths are referenced by exact original Git blob ID
for a future architecture/recovery review; they are not installed or applied
by this selective port.

The common process-local bounded codec is ported for dormant provider
experiments only. The persistent sidecar, Cloudflare and VK observation
projections, queue wiring, grants, migrations and runtime fixtures remain
deferred: they do not have authority to replace native generation diagnostics
or the independently reviewed VK identity lifecycle. Never merge or activate
the old branch as a whole; no legacy CI diagnostic bypass or provisional peer
prototype is imported. A later explicit scope must pin compatible schema,
roles, migration, no-raw-secret logging and runtime correctness.

```text
6bf285f18af4e4c5487001842e2d8bc6dc6e53e1  app/core/services/generation/cloudflare_observation.py
018f65bbf8f99b1d429c8da5a4d4be226c6591a7  app/publication_queue/lifecycle_observation.py
87c7dc605feec5b80816b64c6a97512e1403132c  app/publication_queue/observation_lane.py
ed09bdeda57ba38737fe4a7df4c470c59c9964f0  app/publication_queue/vk_observation.py
5185825a34cecf05c3d75cab6051e2b4b31b434f  deploy/provider-observation/README.md
77a6551ceecede08fcfb9d131e28595eebb90c26  deploy/provider-observation/cloudflare-stages-revert.sql
22ccbb14ff63bb62f0d87622d0e373a34ca986d8  deploy/provider-observation/cloudflare-stages.sql
0e37e8e26386eae00dbe0405e003b745c5b20e09  deploy/provider-observation/revert.sql
67cb0a6c57c75fc7218a139d576c6ce664085282  deploy/provider-observation/runtime-projection-revert.sql
e13135167780a842bcc930c6d2fb2c58f29ce93e  deploy/provider-observation/runtime-projection.sql
78c61cca64979cdd8b44651cfcba0d0a95924456  deploy/provider-observation/schema.sql
3ca28eecb5371ec09f67404f9b170bec8a762c31  deploy/provider-observation/vk-stages-revert.sql
23d2bafc79ee410280f6053baecbb6c862246115  deploy/provider-observation/vk-stages.sql
54510abc04ca188f3d776bb3bd40bf97fca64d3c  docs/generation/provider-observation-scenarios.tsv
dfc7f6c9fd24d383673b026924480a60eb609af2  docs/generation/provider-observation.md
29ced7e422ae38a03c895477367e24f8b2cde55b  f6_tests/test_provider_observation_cf_migration_pg.py
ede961816229bc5e85e79a6fa8ffd39e9b9e424f  f6_tests/test_provider_observation_persistence_pg.py
e1a02e981762e3d55f4699e6a3cf237de074bf6f  f6_tests/test_provider_observation_pg.py
53a62a6c2de1301d6b9df5b2f5664d71a1889bd8  f6_tests/test_provider_observation_runtime_pg.py
7d16ad207cbfa7fb1a90d12a77d00b12cbf35333  f6_tests/test_provider_observation_vk_migration_pg.py
021e300b19edce1eaa17218df20af83f3ebfa8a8  offline_tests/additional_generation_routes/test_cloudflare_observation.py
7e71615498fb644ef8752d35952e9c90e7df07d9  offline_tests/additional_generation_routes/test_lifecycle_observation.py
c7c4f0b64a208638a8e0280e56e4d49a427971b8  offline_tests/additional_generation_routes/test_observation_lane.py
e83d82f61d771f7982de5587cbe57e2236028730  offline_tests/additional_generation_routes/test_provider_observation_runner.py
f27b82bdb1bf12f907d54911fa8ed4211e86175f  offline_tests/additional_generation_routes/test_vk_observation.py
```
