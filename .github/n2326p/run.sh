#!/usr/bin/env bash
# N2326P: one capture from a running router for the #2326 capture PR (llm-d/llm-d-router). Run it from the root of
# a checkout of the PR's code; the fork workflow (n2326p-capture.yaml) does that on a run-only branch.
#   1. kind dev env as documented (make env-dev-kind) with KV_CACHE_ENABLED=true and 4 llm-d-inference-sim decode
#      pods (KV cache 1024 blocks of 16 tokens each, KV events to the router); the EPP image is built from this tree.
#   2. RED: the stock deployment (no --enable-scheduling-capture) must answer POST /debug/capture/start with 404.
#   3. The flag is added with kubectl patch; an inference-perf shared_prefix load runs through the gateway while a
#      capture runs (start, stop, records), then `go run ./tools/doctor analyze` twice on the same file (compared
#      byte for byte) and at four other capacities.
#   4. checks.txt, summary.json and result.md are written to the out dir (kit/fill_body.py makes the PR body).
# Usage: run.sh <out dir>     Needs docker, kind, kubectl, helm, envsubst, make, go (go.mod's version), python3 >= 3.12,
# curl and git. Env: SKIP_ENV=1 reuses a running dev cluster whose EPP is still stock; RATE (default 4 requests/s),
# LOAD_S (default 300 s). Exit 0 only when every check passes.
set -euo pipefail

OUT=${1:?usage: run.sh <out dir>}
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
exec > >(tee -a "$OUT/run.log") 2>&1

CLUSTER=${KIND_CLUSTER_NAME:-llm-d-router-dev}   # Makefile.kind.mk: KIND_CLUSTER_NAME ?= $(PROJECT_NAME)-dev
CTX=kind-$CLUSTER
GW=http://localhost:${KIND_GATEWAY_HOST_PORT:-30080}
MODEL=TinyLlama/TinyLlama-1.1B-Chat-v1.0         # kind-dev-env.sh default outside E/PD disaggregation
SIMS=4
RATE=${RATE:-4}
LOAD_S=${LOAD_S:-300}
CAP_BLOCK=16                                      # the simulators' --block-size: fleet blocks need no conversion
IP_REF=beb83ef06b59cc75938fb26ec8a6abcd04d64602   # kubernetes-sigs/inference-perf main, read 12-09
MPORT=19090
M=http://127.0.0.1:$MPORT
WORK=${RUNNER_TEMP:-${TMPDIR:-/tmp}}/n2326p-work
mkdir -p "$WORK"
PF=
EPP=

k() { kubectl --context "$CTX" "$@"; }
step() { printf '\n== %s | %s\n' "$(TZ=Asia/Kolkata date '+%m-%d %H:%M:%S IST')" "$*"; }
die() { printf 'STOP: %s\n' "$*" >&2; exit 1; }
pf_stop() {
  if [[ -n ${PF:-} ]]; then kill "$PF" 2>/dev/null || true; wait "$PF" 2>/dev/null || true; PF=; fi
}
pf_start() {   # pf_start <pod>: forward the pod's metrics port 9090 to $MPORT; wait for GET /metrics 200
  pf_stop
  k port-forward "pod/$1" "$MPORT:9090" > "$WORK/pf.log" 2>&1 &
  PF=$!
  local _
  for _ in $(seq 90); do
    [[ $(curl -s -o /dev/null -w '%{http_code}' "$M/metrics" || true) == 200 ]] && return 0
    sleep 2
  done
  die "metrics server of $1 not reachable on :$MPORT (pf.log: $(tail -2 "$WORK/pf.log" | tr '\n' ' '))"
}
epp_pod() {    # the newest Running pod of the EPP deployment
  local sel
  sel=$(k get deploy "$EPP" -o jsonpath='{.spec.selector.matchLabels}' |
    python3 -I -c 'import json,sys; print(",".join("%s=%s" % kv for kv in sorted(json.load(sys.stdin).items())))')
  k get pods -l "$sel" --field-selector=status.phase=Running --sort-by=.metadata.creationTimestamp -o name |
    tail -1 | cut -d/ -f2
}
epp_args() { k get deploy "$EPP" -o jsonpath='{.spec.template.spec.containers[?(@.name=="epp")].args}'; }
diag() {
  local rc=$?
  pf_stop
  if [[ -n $EPP ]]; then k logs "deploy/$EPP" --tail=3000 > "$OUT/epp.log" 2>&1 || true; fi
  if (( rc != 0 )); then
    step "diagnostics (exit $rc)"
    k get pods -o wide > "$OUT/diag_pods.txt" 2>&1 || true
    k get events --sort-by=.lastTimestamp > "$OUT/diag_events.txt" 2>&1 || true
    k logs deploy/vllm-d -c vllm --tail=300 > "$OUT/diag_sim.log" 2>&1 || true
  fi
}
trap diag EXIT

step "provenance"
# On the fork the run commit (subject below, see COMMIT_MSG.txt) sits on the PR head; run elsewhere, HEAD is the code.
if [[ $(git log -1 --format=%s HEAD) == 'N2326P: one-off capture run on this fork (not for upstream)' ]]; then
  PR_HEAD=$(git rev-parse HEAD^)
else
  PR_HEAD=$(git rev-parse HEAD)
fi
echo "$PR_HEAD" > "$OUT/pr_head.txt"
{
  echo "checkout $(git rev-parse HEAD) $(git log -1 --format=%s HEAD)"
  echo "pr_head $PR_HEAD $(git log -1 --format=%s "$PR_HEAD")"
  echo "docker $(docker version --format '{{.Server.Version}}' 2>/dev/null || echo ?)"
  echo "$(kind version 2>/dev/null || echo 'kind ?')"
  echo "kubectl $(kubectl version --client 2>/dev/null | head -1 || echo ?)"
  echo "helm $(helm version --short 2>/dev/null || echo ?)"
  echo "$(go version 2>/dev/null || echo 'go ?')"
  echo "$(python3 --version 2>/dev/null || echo 'python3 ?')"
} | tee "$OUT/provenance.txt"
for c in docker kind kubectl helm envsubst make go python3 curl git; do
  command -v "$c" > /dev/null || die "'$c' is not installed"
done

step "inference-perf at $IP_REF"
python3 -m venv "$WORK/ipvenv"
"$WORK/ipvenv/bin/pip" install -q "inference-perf @ git+https://github.com/kubernetes-sigs/inference-perf@$IP_REF"
# Not --help: at this commit "inference-perf --help" raises TypeError (the replay config's "~20-40% of its size" help
# text reaches argparse unescaped). Import the CLI module instead.
"$WORK/ipvenv/bin/python" -c 'import inference_perf.main'

if [[ ${SKIP_ENV:-0} != 1 ]]; then
  step "kind dev env: KV_CACHE_ENABLED=true VLLM_REPLICA_COUNT_D=$SIMS make env-dev-kind (log: env.log)"
  KV_CACHE_ENABLED=true VLLM_REPLICA_COUNT_D=$SIMS make env-dev-kind > "$OUT/env.log" 2>&1 ||
    { tail -60 "$OUT/env.log"; die "make env-dev-kind failed (env.log)"; }
  tail -4 "$OUT/env.log"
fi

step "deployment"
EPP=$(k get deploy -o name | sed -n 's#^deployment.apps/\(.*-endpoint-picker\)$#\1#p' | head -1)
[[ -n $EPP ]] || die "no *-endpoint-picker deployment in $CTX"
ready=$(k get deploy vllm-d -o jsonpath='{.status.readyReplicas}')
[[ $ready == "$SIMS" ]] || die "vllm-d has ${ready:-0} ready replicas, want $SIMS"
sargs=$(k get deploy vllm-d -o jsonpath='{.spec.template.spec.containers[?(@.name=="vllm")].args}')
kv=$(grep -o 'kv-cache-size=[0-9]*' <<< "$sargs" | head -1 | cut -d= -f2 || true)
bs=$(grep -o -- '--block-size=[0-9]*' <<< "$sargs" | head -1 | cut -d= -f2 || true)
kvon=$(grep -o 'enable-kvcache=[a-z]*' <<< "$sargs" | head -1 | cut -d= -f2 || true)
[[ $kvon == true && -n $kv && $bs == "$CAP_BLOCK" ]] ||
  die "simulator args: enable-kvcache=$kvon kv-cache-size=$kv block-size=$bs (want true, set, $CAP_BLOCK)"
FLEET=$((SIMS * kv))
{
  echo "epp: deployment $EPP, image $(k get deploy "$EPP" -o jsonpath='{.spec.template.spec.containers[?(@.name=="epp")].image}')"
  echo "epp config: $(k get cm epp-config -o jsonpath='{.data.epp-config\.yaml}' | grep -o 'type: [a-z-]*' | cut -d' ' -f2 | tr '\n' ' ')"
  echo "simulators: $ready x $(k get deploy vllm-d -o jsonpath='{.spec.template.spec.containers[?(@.name=="vllm")].image}')"
  echo "simulator args: $sargs"
  echo "fleet KV blocks: $SIMS x $kv = $FLEET (blocks of $bs tokens)"
} | tee "$OUT/deployment.txt"
k get pods -o wide > "$OUT/pods.txt"

step "RED: stock deployment, no --enable-scheduling-capture"
if epp_args | grep -q -- '--enable-scheduling-capture'; then
  die "the EPP already has the flag: RED needs the stock deployment (run without SKIP_ENV)"
fi
pf_start "$(epp_pod)"
red=$(curl -s -o "$OUT/red_body.txt" -w '%{http_code}' -X POST "$M/debug/capture/start" || true)
echo "POST /debug/capture/start without the flag: HTTP $red (GET /metrics on the same port: 200)" | tee "$OUT/red.txt"
[[ $red == 404 ]] || die "RED: want 404, got $red"

step "flag on: kubectl patch adds --enable-scheduling-capture to the epp container"
idx=$(k get deploy "$EPP" -o jsonpath='{range .spec.template.spec.containers[*]}{.name}{"\n"}{end}' | grep -n '^epp$' | cut -d: -f1)
[[ -n $idx ]] || die "no container named epp in $EPP"
k patch deploy "$EPP" --type=json \
  -p "[{\"op\":\"add\",\"path\":\"/spec/template/spec/containers/$((idx - 1))/args/-\",\"value\":\"--enable-scheduling-capture\"}]"
k rollout status "deploy/$EPP" --timeout=300s
epp_args > "$OUT/epp_args.txt"
pod=$(epp_pod)
k wait --for=condition=Ready "pod/$pod" --timeout=300s
pf_start "$pod"
st=$(curl -s -o "$OUT/status_before.json" -w '%{http_code}' "$M/debug/capture/status" || true)
[[ $st == 200 ]] || die "GET /debug/capture/status with the flag: HTTP $st"

step "gateway smoke request"
code=000
for _ in $(seq 60); do
  code=$(curl -s -o "$WORK/smoke.json" -w '%{http_code}' "$GW/v1/completions" -H 'Content-Type: application/json' \
    -d "{\"model\":\"$MODEL\",\"prompt\":\"n2326p smoke\",\"max_tokens\":4}" || true)
  [[ $code == 200 ]] && break
  sleep 5
done
[[ $code == 200 ]] || die "gateway smoke request: HTTP $code"

cat > "$OUT/inference-perf.yaml" << EOF
load:
  type: constant
  stages:
  - rate: $RATE
    duration: $LOAD_S
api:
  type: completion
  streaming: false
server:
  type: vllm
  model_name: $MODEL
  base_url: $GW
  ignore_eos: true
tokenizer:
  pretrained_model_name_or_path: $MODEL
data:
  type: shared_prefix
  shared_prefix:
    num_unique_system_prompts: 8
    num_users_per_system_prompt: 64
    system_prompt_len: 512
    question_len: 128
    output_len: 16
    seed: 2326
storage:
  local_storage:
    path: $OUT/inference-perf
report:
  request_lifecycle:
    summary: true
    per_stage: false
    per_request: false
EOF

step "capture start (blockSize=$CAP_BLOCK, duration bound 15m)"
curl -sf -X POST "$M/debug/capture/start?blockSize=$CAP_BLOCK&duration=15m" | tee "$OUT/start.json"
echo

step "load: inference-perf shared_prefix 8 x 64 (512 + 128 tokens, 16 out), $RATE/s for ${LOAD_S}s through $GW"
"$WORK/ipvenv/bin/inference-perf" --config_file "$OUT/inference-perf.yaml" > "$OUT/inference-perf.log" 2>&1 ||
  { tail -40 "$OUT/inference-perf.log"; die "inference-perf failed (inference-perf.log)"; }
tail -3 "$OUT/inference-perf.log"
sleep 3

step "capture stop, status, records"
curl -sf -X POST "$M/debug/capture/stop" > "$OUT/stop.json"
curl -sf "$M/debug/capture/records" > "$OUT/capture.ndjson"   # returns after the writer has drained its queue
curl -sf "$M/debug/capture/status" > "$OUT/status.json"
cat "$OUT/status.json"
echo
wc -l < "$OUT/capture.ndjson"

step "probe: does the simulator report usage.prompt_tokens_details.cached_tokens? (same prompt twice)"
pp=$(python3 -c 'print(" ".join("probe%03d" % i for i in range(100)))')
for n in 1 2; do
  curl -sf "$GW/v1/completions" -H 'Content-Type: application/json' \
    -d "{\"model\":\"$MODEL\",\"prompt\":\"$pp\",\"max_tokens\":4}" > "$OUT/probe$n.json" || echo '{}' > "$OUT/probe$n.json"
  sleep 2
done

step "doctor analyze --fleet-kv-blocks $FLEET, twice, then at other capacities"
go run ./tools/doctor analyze --fleet-kv-blocks "$FLEET" "$OUT/capture.ndjson" > "$OUT/ladder.txt"
go run ./tools/doctor analyze --fleet-kv-blocks "$FLEET" "$OUT/capture.ndjson" > "$OUT/ladder_again.txt"
for f in $((FLEET / 4)) $((FLEET / 2)) $((FLEET * 2)) $((FLEET * 4)); do
  go run ./tools/doctor analyze --fleet-kv-blocks "$f" "$OUT/capture.ndjson" > "$OUT/ladder_$f.txt"
done
cat "$OUT/ladder.txt"

step "checks"
python3 -I - "$OUT" "$FLEET" "$SIMS" "$RATE" "$LOAD_S" "$CAP_BLOCK" << 'PY'
import glob, json, os, re, sys

out, fleet, sims, rate, load_s, cap_block = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4], sys.argv[5], sys.argv[6]
p = lambda n: os.path.join(out, n)
rd = lambda n: open(p(n)).read()
checks, info = [], {}


def check(ok, name, detail):
    checks.append(('PASS' if ok else 'FAIL', name, detail))


row_re = re.compile(r'^  (.{17})  (.{36}) +(\S.*)$')
tail_re = re.compile(r'records: (\d+) \((\d+) failed, (\d+) without block hashes\), endpoints: (\d+), blocks: (\d+)')


def ladder(name):
    rows, tail = [], None
    for line in rd(name).splitlines():
        m = row_re.match(line)
        if m:
            rows.append((m.group(1).strip(), m.group(2).strip(), m.group(3).strip()))
        t = tail_re.search(line)
        if t:
            tail = [int(x) for x in t.groups()]
    return rows, tail


rows, tail = ladder('ladder.txt')
check(tail is not None and tail[0] > 0 and tail[1] == 0 and tail[3] == sims, 'records > 0, 0 failed, endpoints == %d' % sims,
      'records %s, failed %s, without hashes %s, endpoints %s, blocks %s' % tuple(tail or ['?'] * 5))
red = rd('red.txt')
check('HTTP 404' in red, 'RED: no flag, start is 404', red.strip())
same = open(p('ladder.txt'), 'rb').read() == open(p('ladder_again.txt'), 'rb').read()
check(same, 'second analyze byte-identical', 'cmp ladder.txt ladder_again.txt: %s' % ('identical' if same else 'DIFFERENT'))

status = json.loads(rd('status.json'))
lines = [l for l in rd('capture.ndjson').splitlines() if l.strip()]
recs = [json.loads(l) for l in lines]
check(len(recs) == status.get('records') and status.get('dropped') == 0 and status.get('stopReason') == 'requested',
      'capture complete', 'ndjson lines %d, status records %s, dropped %s, unfinished %s, stop reason %s, decisions %s, sampled %s'
      % (len(recs), status.get('records'), status.get('dropped'), status.get('unfinished'), status.get('stopReason'),
         status.get('decisions'), status.get('sampled')))
eng = [r['engineCachedTokens'] for r in recs if r.get('engineCachedTokens') is not None]
pred = [r['predictedCachedTokens'] for r in recs if r.get('predictedCachedTokens') is not None]
eps = sorted({c for r in recs for c in r.get('candidates') or []})
picked = {}
for r in recs:
    picked[r.get('endpoint') or '-'] = picked.get(r.get('endpoint') or '-', 0) + 1


def cached(name):
    try:
        u = json.loads(rd(name)).get('usage') or {}
        d = u.get('prompt_tokens_details')
        return None if d is None else d.get('cached_tokens')
    except Exception:
        return None


probe = [cached('probe1.json'), cached('probe2.json')]
engine_reported = len(eng) > 0 or any(v is not None for v in probe)
info.update(records=len(recs), engine_records=len(eng), engine_nonzero=sum(1 for v in eng if v > 0),
            predicted_records=len(pred), predicted_nonzero=sum(1 for v in pred if v > 0), endpoints=eps, picks=picked,
            probe_cached_tokens=probe, engine_reported=engine_reported)
checks.append(('INFO', 'simulator reports cached_tokens', 'records with engineCachedTokens %d of %d (%d > 0); probe cached_tokens %s'
               % (len(eng), len(recs), info['engine_nonzero'], probe)))
ip = sorted(glob.glob(os.path.join(out, 'inference-perf', '**', 'summary_lifecycle_metrics.json'), recursive=True))
ok_n = fail_n = None
if ip:
    s = json.load(open(ip[-1]))
    ok_n, fail_n = (s.get('successes') or {}).get('count'), (s.get('failures') or {}).get('count')
info.update(load_ok=ok_n, load_failed=fail_n)
checks.append(('INFO', 'load', 'inference-perf successes %s, failures %s (%s)' % (ok_n, fail_n, ip[-1] if ip else 'no summary file')))

sweep = []
for f in sorted({fleet // 4, fleet // 2, fleet, fleet * 2, fleet * 4}):
    r, _ = ladder('ladder.txt' if f == fleet else 'ladder_%d.txt' % f)
    sweep.append((f, {n: v for n, _, v in r}))
info.update(fleet=fleet, ladder=rows, tail=tail, sweep=sweep)

with open(p('checks.txt'), 'w') as fh:
    for c in checks:
        fh.write('%s %s: %s\n' % c)
json.dump(info, open(p('summary.json'), 'w'), indent=1)

names = ['Ideal', 'Capacity bound', 'Perfect routing', 'Routed', 'Observed (router)', 'Observed (engine)']
with open(p('result.md'), 'w') as fh:
    fh.write('# N2326P run result\n\n')
    fh.write('Provenance:\n```\n%s\n```\n\n' % rd('provenance.txt').strip())
    fh.write('Deployment:\n```\n%s\n```\n\n' % rd('deployment.txt').strip())
    fh.write('Ladder at the simulators\' capacity (`go run ./tools/doctor analyze --fleet-kv-blocks %d capture.ndjson`):\n```text\n%s```\n\n'
             % (fleet, rd('ladder.txt')))
    fh.write('Capacity sweep (same capture; only the cache models change with capacity):\n\n| fleet KV blocks | %s |\n|---|%s\n'
             % (' | '.join(names), '---|' * len(names)))
    for f, d in sweep:
        fh.write('| %d%s | %s |\n' % (f, ' (simulators)' if f == fleet else '', ' | '.join(d.get(n, '?') for n in names)))
    fh.write('\nChecks:\n```\n%s```\n' % rd('checks.txt'))
    fh.write('\nCapture status:\n```\n%s\n```\n' % json.dumps(status, indent=1))
    fh.write('\nPicks per endpoint: %s\n' % json.dumps(picked))

fails = [c for c in checks if c[0] == 'FAIL']
print(rd('checks.txt'))
sys.exit(1 if fails else 0)
PY
