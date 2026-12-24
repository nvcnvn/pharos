# Spike: uncached prompts in flight, 2026-12-24

Question: does a prompt that an engine is still prefilling delay the other requests on it, and should `est_ttft` (ARCHITECTURE §7) count it? From [issue 6](https://github.com/nvcnvn/pharos/issues/6), item 2, which measured it on SGLang and H200s.

**Answer: yes, on llama.cpp by the whole prefill, and Pharos counts it as 0.** `wait` is 0 while a slot is free, but a free slot isn't a free engine.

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

## Pharos in front of two servers

2 threads and 4 slots each. About 0.6 short chats per second for 40 s, beside four 900–1,200-token prompts. TTFT of the short chats, one run per cell:

| Seed | Short chats | Pharos at `fa95e90`: p50 / p90 / max | With a backlog term: p50 / p90 / max |
|---|---|---|---|
| 1 | 25 | 0.79 / **8.06** / 10.60 s | 0.72 / **1.31** / 1.42 s (first form) |
| 2 | 21 | 0.74 / **8.86** / 9.61 s | 0.80 / **1.45** / 3.22 s |
| 3 | 32 | 0.80 / **7.79** / 9.06 s | 0.86 / **1.66** / 2.06 s |

The long prompts took 8.4–9.3 s without the term and 8.5–9.1 s with it. Without it, the choice between the servers came down to a small difference in their learned prefill speed ("est 1.21s (wait 0.00 …) vs 1.24 next").

The prototype, about 25 lines, not merged: the scheduler keeps, per target, the uncached tokens (estimate minus prefix match) of dispatched requests that have no first byte yet, and `wait` adds that number × `PrefillSecTok`. The first form added it only on targets with a free slot; seeds 2 and 3 are the second form, which adds it on every target.

## To settle before building it

- **A free slot can lose to a full target.** With the prototype, `TestMixedEngineFleet` fails: a request queues for a full target whose requests are short, though another has a slot free and a backlog. That can be the right choice, but a stalled engine would keep its backlog forever. Shrinking a request's share as its prefill time passes may solve both.
- **Peers** don't know each other's backlog. It would be one more gauge per target.
- **The fakes prefill in parallel**, so neither layer 3 nor the simulator can show any of this. They need one prefill at a time per engine first.
- **Not measured [U]:** Ollama, Metal or a GPU, vLLM and SGLang (they mix prefill chunks with decoding, so the delay may be only part of the prefill), and real conversations. By ARCHITECTURE §14 the routing claim is settled by a scenario run (`examples/mac-native`), not by this spike.
