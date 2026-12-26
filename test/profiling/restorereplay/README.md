# Restore cost replay

Does a charge for restoring cached tokens from CPU memory change routing, and does it help? That is the question of [#5421](https://github.com/llm-d/llm-d-router/issues/5421). The test replays a request trace against simulated pods and compares factors for the charge.

Real parts of the router: `inflight-load-producer`, `prefix-cache-affinity-filter` and the score of `token-load-scorer`. The test adds `factor * restored tokens` to the token load of each endpoint, where the restored tokens are the cached blocks past the endpoint's GPU chain.

Simulated parts, in virtual time:

- Each pod has a GPU cache and a CPU tier with LRU eviction, and serves prefills one after the other. Every computed block is also written to the CPU tier.
- A restore uses the pod's link to CPU memory and does not block the prefills of other requests, as with vLLM's asynchronous loads.
- The router sees the caches without delay.

## Run

The traces are the [Mooncake FAST'25 traces](https://github.com/kvcache-ai/Mooncake/tree/main/FAST25-release/traces).

```sh
RESTORE_TRACE=conversation_trace.jsonl go test -run TestRestoreReplay -v -timeout 30m ./test/profiling/restorereplay/
```

`RESTORE_SCENARIO=pods,gpuTokens,cpuTokens,speedup,affinityThreshold` changes the setting, `8,400000,1600000,2,0.8` by default. An `affinityThreshold` of 0 leaves the affinity filter out. `RESTORE_COSTS=0.035,1` sets the time to restore a token over the time to compute one.

## Results

Eight pods, 100 us of prefill per token, 400,000 tokens of GPU cache and 1.6 million of CPU cache per pod, both traces at twice their speed. Mean TTFT over five seeds in ms, and in parentheses the share of requests for which the charge picked another endpoint. The runs of one cell differ by up to 5% between seeds.

A restore costs 0.035 of the prefill, as measured on an L4 in #5421:

| Trace | Affinity filter | factor 0 | 0.035 | 0.25 | 1 |
|---|---|---|---|---|---|
| conversation | yes | 1,544 | 1,560 (0.00%) | 1,554 (0.20%) | 1,603 (2.55%) |
| toolagent | yes | 908 | 913 (0.00%) | 910 (0.13%) | 944 (1.89%) |
| conversation | no | 1,815 | 1,820 (0.03%) | 1,867 (0.75%) | 2,660 (5.96%) |
| toolagent | no | 1,054 | 1,038 (0.02%) | 1,080 (0.36%) | 1,506 (3.68%) |

A restore costs as much as the prefill, like a very slow storage tier:

| Trace | Affinity filter | factor 0 | 0.25 | 1 |
|---|---|---|---|---|
| conversation | yes | 2,033 | 2,038 (0.20%) | 2,058 (2.17%) |
| toolagent | yes | 1,292 | 1,294 (0.13%) | 1,301 (1.54%) |
| conversation | no | 2,310 | 2,410 (0.87%) | 2,839 (5.92%) |
| toolagent | no | 1,463 | 1,485 (0.39%) | 1,639 (3.74%) |

- At a realistic factor the charge is small next to the differences in backlog, so it changes almost nothing.
- A larger factor sends requests away from the pod that holds their conversation in CPU memory. The next turns then find less: on the conversation trace with the filter, the recomputed share of the prompt goes from 72.6% to 73.9% at factor 1, and without the filter from 77.6% to 86.5%.
- Half the trace's speed, or a GPU cache of 100,000 tokens per pod, gives the same picture. With an `affinityThreshold` of 0.5, where a prompt that is only in CPU memory still counts as sticky, factor 1 changes nothing either (1,541 and 1,543 ms).
