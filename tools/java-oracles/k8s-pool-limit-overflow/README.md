# Kubernetes pool limit overflow — original Java evidence

Baseline `8a681ff4a83badd28f8350f68f227737e8cb5ce8`.
[Java issue #301](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/301).

The driver evaluates the exact provider expression
`Math.max(1, backends.size() * perPod)` and passes it to seven unchanged
original ordinary-pool classes. No stand-ins, external jars, network or cluster.
The full provider and API validation runtime are **not executed**. Their
connection is source analysis; FunctionSpec has @Min(1), no field @Max.

Four cases hold two endpoints and attempt only two acquisitions:

| Per-Pod concurrency | Computed global limit | Second admitted |
|---:|---:|---|
| 4 | 8 | yes |
| 1073741823 | 2147483646 | yes |
| 1073741824 | 1 | no |
| 2147483647 | 1 | no |

An increase in positive concurrency collapses admission to one through signed
32-bit multiplication. This is a rare numeric boundary, not a measured common
workload problem. No billion-sized allocation or invocation load is involved.

Reproduce locally with JDK 25; output directory must not already exist:

```sh
python3 tools/java-oracles/k8s-pool-limit-overflow/run.py \
  --java-repo "$JAVA_REPO" --jdk /path/to/jdk-25 \
  --output /tmp/nanofaas-pool-overflow-replay
```

The runner verifies original source and driver/result hashes, compiles unchanged
pool sources and compares all observations. Provider and FunctionSpec reference
sources are separately hashed, not compiled. Root replay passed four cases.
Canonical SHA256: `f79721f84166c7ced1dfb49876a12b1d48f13363217d085dc54b7993365434c9`.
Rust correction requires a separate compatibility decision (D27).
