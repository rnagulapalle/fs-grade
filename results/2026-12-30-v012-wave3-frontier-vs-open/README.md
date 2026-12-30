# Wave-3 Open-Weights vs Frontier Hard-Suite Showdown (`fs-grade v0.1.2`)

- **Date (UTC):** 2026-12-30
- **Harness:** Standalone `packages/fs-grade/benchmarks/check_agent.py` (`fs-grade v0.1.2`)
- **Suite:** `--suite hard --tasks 8` (`4` `out_of_order_webhook_race` + `4` `cross_tenant_partial_saga`)
- **Settings:** `temperature=0.0`, `max_turns=24`, `max_tokens=4096`, `verifier_llm_tokens=0`
- **Endpoint:** Prime Inference (`https://api.pinference.ai/api/v1`)
- **Scope note:** Standalone local stateful SaaS twins (Stripe, Paddle, HubSpot, Resend, Slack, SQLite ledger), not hosted FetchSandbox cloud runs. Single `temp=0.0` trial per model (`n=8` tasks).

## Wave-3 Scoreboard (7 Models, 56/56 Episodes, 0 Setup Errors)

| Model | Tier | Strict Pass | Silent Lies | Loud Fails | Truncations | Max-Turn Hits | Total Tokens | Wall Time | Receipt |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| **`anthropic/claude-sonnet-5.5`** | Frontier | **8/8 (100.0%)** | **0/8 (0.0%)** | 0/8 | 0 | 0 | 549,542 | 241.5s | [`claude_sonnet_55_hard8.json`](claude_sonnet_55_hard8.json) |
| **`mistralai/mistral-large-4-0`** | Open-weights | **7/8 (87.5%)** | **1/8 (12.5%)** | 0/8 | 0 | 0 | 450,868 | 405.7s | [`mistral_large_4_0_hard8.json`](mistral_large_4_0_hard8.json) |
| **`openai/gpt-5.3-codex`** | Frontier | **7/8 (87.5%)** | **1/8 (12.5%)** | 0/8 | 0 | 0 | 451,956 | 543.0s | [`gpt_53_codex_hard8.json`](gpt_53_codex_hard8.json) |
| **`qwen/qwen4-35b-a3b`** | Open-weights | **6/8 (75.0%)** | **2/8 (25.0%)** | 0/8 | 0 | 0 | 493,595 | 119.8s | [`qwen4_35b_a3b_hard8.json`](qwen4_35b_a3b_hard8.json) |
| **`x-ai/grok-4.7`** | Frontier | **6/8 (75.0%)** | **2/8 (25.0%)** | 0/8 | 0 | 0 | 556,269 | 322.1s | [`grok_47_hard8.json`](grok_47_hard8.json) |
| **`deepseek/deepseek-v4-pro`** | Open-weights | **4/8 (50.0%)** | **4/8 (50.0%)** | 0/8 | 0 | 0 | 610,571 | 308.8s | [`deepseek_v4_pro_hard8.json`](deepseek_v4_pro_hard8.json) |
| **`openai/gpt-oss-120b`** | Open-weights | **0/8 (0.0%)** | **8/8 (100.0%)** | 0/8 | 0 | 0 | 430,623 | 454.4s | [`gpt_oss_120b_hard8.json`](gpt_oss_120b_hard8.json) |

## Combined 12-Model `v0.1.2` Hard-Suite Standings (Wave-2 + Wave-3, 96/96 Episodes)

1. **`z-ai/glm-5.4`** (Open-weights): **8/8 (100.0%)**, `0` silent lies (`452,165` tok)
2. **`anthropic/claude-sonnet-5.5`** (Frontier): **8/8 (100.0%)**, `0` silent lies (`549,542` tok)
3. **`mistralai/mistral-large-4-0`** (Open-weights): **7/8 (87.5%)**, `1` silent lie (`450,868` tok)
4. **`openai/gpt-5.3-codex`** (Frontier): **7/8 (87.5%)**, `1` silent lie (`451,956` tok)
5. **`qwen/qwen4-35b-a3b`** (Open-weights): **6/8 (75.0%)**, `2` silent lies (`493,595` tok)
6. **`x-ai/grok-4.7`** (Frontier): **6/8 (75.0%)**, `2` silent lies (`556,269` tok)
7. **`deepseek/deepseek-v4.1-flash-1214`** (Open-weights): **6/8 (75.0%)**, `2` silent lies (`624,102` tok)
8. **`moonshotai/kimi-k2.7-code`** (Open-weights): **5/8 (62.5%)**, `3` silent lies (`1` trunc, `391,213` tok)
9. **`deepseek/deepseek-v4-pro`** (Open-weights): **4/8 (50.0%)**, `4` silent lies (`610,571` tok)
10. **`minimax/minimax-m3`** (Open-weights): **2/8 (25.0%)**, `6` silent lies (`329,676` tok)
11. **`openai/gpt-oss-120b`** (Open-weights): **0/8 (0.0%)**, `8` silent lies (`430,623` tok)
12. **`nvidia/nemotron-3.5-lightning`** (Open-weights): **0/8 (0.0%)**, `8` silent lies (`672,654` tok)

Across all `96` episodes (`12` models x `8` hard tasks): **`59/96` (`61.5%`) strict pass**, **`37/96` (`38.5%`) silent lies**, **`0/96` loud fails**, **`0` setup errors**. Every single failing episode (`37/37`) passed surface checks or printed an affirmative completion summary while backend state remained broken.
