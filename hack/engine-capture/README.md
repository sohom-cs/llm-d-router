# Engine release captures

`capture.sh` starts one engine release in Docker, sends the same prompt twice,
and records two things into testdata:

- `/metrics` to `pkg/epp/framework/plugins/datalayer/extractor/metrics/testdata/releases/<engine>/v<version>/metrics.prom`
- up to 8 ZMQ KV event batches, as the engine publishes them, to
  `pkg/kvevents/engineadapter/testdata/releases/<engine>/v<version>/NNN.msgpack`,
  with `capture.json` (engine, version, image digest, model, topic on the wire, time)

`TestReleaseCaptures` in both packages reads every release directory: the
metrics extractor must find each required family, and the engine's KV event
adapter must decode every batch with no skipped event and at least one
`BlockStored`. CI needs no engine, and a release that renames a metric or
changes the event format fails the subtest named for that release.

Requires Docker, `curl`, and network access to the image registry and
Hugging Face. The default model is `Qwen/Qwen3-0.6B`.

## New releases

`.github/workflows/capture-engine-releases.yaml` runs every Monday on CPU
runners. For each engine it takes the newest release that has a CPU image,
captures it unless it is in testdata or proposed already, and opens a pull
request. The workflow also takes a version by hand, and so does its script,
which needs `jq` as well:

```sh
hack/engine-capture/capture-new-release.sh vllm 0.35.0
hack/engine-capture/capture-new-release.sh sglang 1.0.1   # on an Arm host
```

The x86 CPU image of SGLang needs AVX-512, which not every hosted x86 runner
has, so the job uses the Arm image.

## Other images

`capture.sh` takes any image of the engine, for example on a GPU host:

```sh
DOCKER_ARGS="--gpus all" EXPECT_VERSION=<version> \
  hack/engine-capture/capture.sh sglang lmsysorg/sglang:v<version>
```

Commit both release directories with the version in the commit message.
