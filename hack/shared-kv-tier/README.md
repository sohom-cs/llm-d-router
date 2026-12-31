# Routing arms for a shared KV tier

Routes multi-turn sessions over several vLLM instances in three ways, and counts how often a session changes its instance. A shared KV tier, for example the vLLM `fs` tier on a 3FS mount, can only help on such a change: on every other turn the instance has the history in its own caches. For [vllm-project/vllm#79275](https://github.com/vllm-project/vllm/issues/79275).

| Arm | File | A turn goes to |
|---|---|---|
| Sticky | `sticky.yaml` | the instance of the session's first turn |
| Random | `random.yaml` | any instance |
| Prefix-aware | `prefix.yaml` | the instance that served the longest prefix of the prompt, unless its queue or its KV cache is fuller than those of the others (the default scoring of llm-d-router) |

## Run

The router is one process in front of the instances and needs no Kubernetes.

1. Build it: `go build -o router ./cmd/router`
2. Put the vLLM instances into `endpoints.yaml`.
3. Start one arm in this directory. Clients then use port 8080 as they would use vLLM:

   ```bash
   COORDINATOR_EPP_CONFIG_FILE=prefix.yaml ./router --config router.yaml > router.log
   ```

4. Replay the workload with two headers on each request: `x-session-id: <session>` for the sticky arm, and `x-request-id: <session>-<turn>` for the count (letters, digits and dashes only).
5. Count:

   ```bash
   python3 session_moves.py router.log
   ```

Restart the router between two runs, because it remembers which instance served which prefix.

With two [simulators](https://github.com/llm-d/llm-d-inference-sim) instead of vLLM, 60 sessions of 6 turns and enough load for queues, this prints for the prefix-aware arm:

```text
sessions                                  60
  on more than one instance               16 (26.7%)
turns after the first                    300
  on another instance than before         34 (11.3%)
    that never served the session         16 (5.3%)
    that served an earlier turn           18 (6.0%)
```

The random arm changes the instance on 50.3% of the turns, the sticky arm on none.

## What the count shows

- `that never served the session`: without a shared tier, the instance computes the whole history again. This is the share of turns in which the shared directory can save prefill.
- `that served an earlier turn`: the instance may still hold the history up to that turn, and the shared tier can add the rest.

The prefix-aware arm learns from its own routing which instance holds which prefix. It doesn't know yet that every instance can read the shared directory. That needs the origin that [vllm-project/vllm#78143](https://github.com/vllm-project/vllm/pull/78143) adds to the KV events.
