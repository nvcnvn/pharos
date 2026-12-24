# Spike: uncached prompts in flight, 2026-12-24

Question: does a prompt that an engine is still prefilling delay the other requests on it, and should `est_ttft` (ARCHITECTURE §7) count it? From [issue 6](https://github.com/nvcnvn/pharos/issues/6), item 2, which measured it on SGLang and H200s.

**Answer: yes, on llama.cpp and Ollama by the whole prefill, and Pharos counted it as 0.** `wait` was 0 while a slot was free, but a free slot isn't a free engine. Built the same day as `BacklogSec` (ARCHITECTURE §7 and §8).

Setup: llama.cpp v1.2.0 (the `server-v1.2.0` image's binary), Qwen2.5-0.5B-Instruct Q4_K_M, a 4-core Xeon, CPU only, about 4.4 ms per prefilled token. Prompts are random words, so nothing is cached unless said.

## One server, 4 slots, always at least one free

Time to first token of a 105-token request, 3 repeats each:

| Beside it, on another slot | TTFT |
|---|---|
| nothing | 0.39–0.41 s |
| 1 request decoding | 0.44–0.49 s |
| 3 requests decoding | 0.46–0.49 s |
| a 500-token prefill | 2.23–2.25 s |
| a 1,000-token prefill | 4.37–4.43 s |
| a 2,000-token prefill | 9.18–9.29 s |

- The delay is the other prompt's prefill time, in full: prefills run one after the other. Decoding neighbours barely matter here.
- **A cached prefix doesn't help.** A follow-up with 724 of its ~750 tokens cached: 0.15 s alone, 6.3–6.5 s beside a 1,500-token prefill. Sending it cold to an idle server would have taken 2.8 s, so prefix affinity picks the wrong server in this case.
- **Slot choice** (ARCHITECTURE §16, question 3): with free slots, the server gave each of 3 returning conversations the slot that held its prefix (`cache_n` 324 of 349 tokens). Not tried: the holding slot being busy.

## Ollama

0.40.25 (the image's binary, which runs `llama-server` underneath), the same model, 4 slots, native API, 2 repeats each:

| Request | TTFT | `prompt_eval_duration` |
|---|---|---|
| 105 uncached tokens, alone | 0.28–0.29 s | 0.27 s |
| the same beside 3 decoding | 0.32–0.40 s | 0.29–0.36 s |
| the same beside a 1,500-token prefill | 4.43–4.47 s | **1.77–1.85 s** |
| 624 of 649 tokens cached, beside a 1,500-token prefill | 4.29–4.31 s | 1.60–1.63 s |

The same delay. Ollama also counts part of the wait as the request's own prefill time, so learning speed from it would make the target look 6× slower. llama.cpp's `prompt_ms` doesn't (0.30–0.31 s beside a prefill, 0.28–0.35 s alone).

## Pharos in front of two servers

Two llama.cpp v1.2.0, 2 threads and 4 slots each. About 0.6 short chats per second for 40 s, beside four 900–1,200-token prompts. TTFT of the short chats, one run per cell; old and new ran within about a quarter of an hour, since the machine's speed drifted by about 1.4× over the day:

| Seed | Short chats | Before (`fa95e90`): p50 / p90 / max | With `BacklogSec`: p50 / p90 / max |
|---|---|---|---|
| 1 | 25 | 0.55 / **5.46** / 6.96 s | 0.49 / **0.74** / 1.28 s |
| 2 | 21 | 0.57 / **5.26** / 6.16 s | 0.55 / **0.69** / 2.11 s |
| 3 | 32 | 0.58 / **4.78** / 6.38 s | 0.55 / **0.83** / 0.99 s |
| 4 | 30 | 0.47 / **5.73** / 7.54 s | 0.45 / **0.72** / 1.01 s |

The long prompts took 5.8–6.2 s before and 5.9–6.3 s after. Before, the choice between the servers came down to a small difference in their learned prefill speed ("est 1.21s (wait 0.00 …) vs 1.24 next").

## Simulator

The fakes prefilled side by side, so nothing below layer 4 could show this; Ollama and llama.cpp fakes now take turns. With that, 12/24/48 users × seeds 1–3, the term on against off: p50 TTFT better on 7 of 9 pairs and within 5% on the other 2; p95 better by 25–54% on 3 (12 and 24 users) and within 11% on the rest; cache hits within 1 point or better; 1–2 more model loads on 6 of 9. At 48 users both builds tie with round-robin on cache hits.

## Still open

- **Metal, a GPU, vLLM and SGLang [U].** The last two mix prefill chunks with decoding, so the delay may be only part of the prefill, and the term may overstate it.
- **A scenario run** (`examples/mac-native`), which settles a routing claim by ARCHITECTURE §14: `--scenario cold-burst` and `coding` with `--repeat`, against a build of `fa95e90`.
- **A request may queue for a full target** whose requests are short while another has a slot free and a backlog. The backlog runs down and every scrape re-runs the queue, so that lasts a second or so at a time.
- **A load under way** still isn't counted for a request that joins it (§7).
