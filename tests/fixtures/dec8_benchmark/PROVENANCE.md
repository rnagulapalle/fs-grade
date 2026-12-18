# Dec 8, 2026 Benchmark CSV Fixtures — Provenance

Extracted verbatim from git commit `cd202454` (`codex/lead-intake-benchmark-blog-20261208`) so `packages/fs-grade/tests/test_benchmark_verification.py` is self-contained without hardcoded external worktree paths.

- `lead-intake-restart.csv` (45 runs, 46 lines): `sha256:fcc0779d73c089e8f37a66487ec3c2b244271bddad0d754246639615f047d996`
- `stripe-readback-loss.csv` (144 views, 145 lines): `sha256:ee7d7937a37470bd3bd4e61df89f9b5e5ee7f01af9dc8b2e2d3fb5ffaf95b2c5`

Re-extraction command:
```bash
git show cd202454:frontend/public/blog-assets/n8n-lead-intake-crash-recovery-benchmark/lead-intake-restart.csv > packages/fs-grade/tests/fixtures/dec8_benchmark/lead-intake-restart.csv
git show cd202454:frontend/public/blog-assets/n8n-lead-intake-crash-recovery-benchmark/stripe-readback-loss.csv > packages/fs-grade/tests/fixtures/dec8_benchmark/stripe-readback-loss.csv
```
