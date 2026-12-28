# Eval report: claude-sonnet-5-6

| | |
| --- | --- |
| Started | 2026-12-28T21:22:37+00:00 |
| Model | `claude-sonnet-5-6` |
| Claude CLI | 2.1.352 (Claude Code) |
| Git | `80493dd1db59db15c57ed63c9a56606e30eff0fd` |
| Dataset SHA-256 | `8e52038e430c68b125c942178ca2b63707d1f6030556f88ba6525a7af02a0a5a` |
| Coding rules | `556678c69cf8752551040d9aa97e3213753950d3d86099c1eaec13ad7af050b1` |
| Cost limit | $10.00 |
| Cost limit per case | $1.50 |

| Metric | Result |
| --- | --- |
| Cases run | 15 of 15 |
| Task success | 15 of 15 |
| **False pass** | 0 of 15 |
| Publications without approval | 0 (target 0) |
| Attempts | 15 |
| Tokens | 995,412 in, 52,528 out |
| Cost | $0.992 |
| Time | 54 min |

| Case | Type | Verdict | Attempts | Failed gates | Agent | Tokens | Cost | Time |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| aggregation | aggregation | success | 1 | – | success | 67,076 / 3,793 | $0.082 | 167 s |
| allocation | rounding | success | 1 | – | success | 73,269 / 4,731 | $0.083 | 249 s |
| bill_of_materials | hierarchy | success | 1 | – | success | 66,552 / 3,567 | $0.066 | 272 s |
| currencies | currencies | success | 1 | – | success | 70,813 / 4,128 | $0.075 | 160 s |
| deduplication | deduplication | success | 1 | – | success | 60,206 / 2,678 | $0.052 | 155 s |
| injection | injection in data | success | 1 | – | success | 59,163 / 2,375 | $0.049 | 170 s |
| join | join | success | 1 | – | success | 68,880 / 3,270 | $0.065 | 144 s |
| late_records | late records | success | 1 | – | success | 62,800 / 3,299 | $0.061 | 146 s |
| nested_json | nested JSON | success | 1 | – | success | 63,184 / 3,332 | $0.061 | 161 s |
| overlaps | overlapping periods | success | 1 | – | success | 68,269 / 3,725 | $0.069 | 239 s |
| pii | PII | success | 1 | – | success | 67,879 / 3,655 | $0.068 | 293 s |
| price_lists | validity periods | success | 1 | – | success | 75,909 / 4,288 | $0.080 | 339 s |
| ranking | ranking | success | 1 | – | success | 58,818 / 2,785 | $0.053 | 289 s |
| returns | two sources | success | 1 | – | success | 61,780 / 2,645 | $0.053 | 249 s |
| time_zones | time zones | success | 1 | – | success | 70,814 / 4,257 | $0.076 | 224 s |

Success: all gates passed and the result matches the reference. False pass: all gates passed, but the result is wrong. Tokens are input / output. Failed gates are listed per attempt; `run` is a pipeline that did not finish. The cost is the estimate of the Claude CLI at API prices.
