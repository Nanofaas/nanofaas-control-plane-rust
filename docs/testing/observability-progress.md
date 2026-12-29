# Effective configuration and ownership metrics

The executable accepts `--dump-config` alongside its normal startup arguments.
It validates the effective configuration and prints JSON before creating runtime
state, reading the catalog or binding either listener. Persistent mode is the
default; the dump reports `catalog_path` (the Java `build/nanofaas/functions.json`
default or the `--catalog-path`/`NANOFAAS_REGISTRY_PATH` override) and
`catalog_max_bytes`. `--experimental-in-memory` is an optional volatile test
mode and is rejected together with an explicit catalog path. Unsupported
configuration inputs still fail. This is diagnostic output, not a
configuration-file format accepted on startup.

`GET /actuator/prometheus` is exposed only on the management listener. The
`--metrics-profile basic` default exports `execution_store_size` (retained terminal
outcomes) and `execution_in_flight_records` (live executions). The `advanced`
profile adds `invocation_execution_reservations`,
`invocation_canonical_input_bytes`, and `execution_waiters_retained`, taken from
the actual admission counters. It also adds `function_capacity_retired_generations`
and `execution_expiry_queue_depth`, which is 1 while the expiry pass has retained
records to examine and 0 otherwise, as in Java. Input bytes follow the admission
accounting policy; they do not measure heap allocations or process RSS. There are
no JVM metrics or fabricated counters. `soak` shows the same as `advanced`; the
name stays for the settings that use it.

As in Java, `advanced` also has the `scheduler_pending`, `_claimed`, `_submitting`
and `_delayed` totals and the `reactor_netty_http_server_data_*` and
`_response_time_seconds` families. To have the last two under `basic`, start with
`--management.metrics.enable.reactor.netty.http.server=true`.

## Java parity

Both servers were built with the same modules, given the same traffic (an
`EXTERNAL` function, an autoscaled Docker function and the HTTP error cases) and
scraped with the `soak` profile. Every Rust family exists in Java with the same
type and labels. These are the readings whose source differs:

| Family | Rust source |
| --- | --- |
| `http_server_requests_seconds` | From the request head to the drop of the response body, on both listeners. A caller that leaves before the response head has status, outcome and URI `UNKNOWN` |
| `reactor_netty_http_server_*` | The same exchange on the API listener. Byte counts are body bytes |
| `process_*`, `system_*`, `disk_*` | `getrusage`, `getrlimit`, `getloadavg`, `statvfs`, `/proc` and cgroup v2. CPU use is a fraction of the CPU quota or affinity since the previous scrape |
| `application_started_time_seconds`, `application_ready_time_seconds` | Time from `main` to initialized state and to accepting requests |
| `logback_events_total` | Structured events and startup or background diagnostics, by level |
| `replica_snapshot_*` | Provider reads. `periodic` is the autoscaler and concurrency governor, `freshness` an API request. `rejected` stays 0: targets wait for a probe slot and are never refused |
| `nanofaas_gc_metrics_source` | `source="unavailable"`, Java's value for a runtime without a usable collector |
| `gateway_service_target_load` | Registered scaling targets, in every profile |

These Java families have no Rust counterpart:

| Family | Reason |
| --- | --- |
| `jvm_*` | Rust has no JVM, managed heap, collector, class loader or JIT compiler |
| `nanofaas_jfr_*` | Java Flight Recorder exists only in the JVM |
| `executor_*` | State of Java's `deploymentWakeUpExecutor` thread pool. Rust wakes deployments with async tasks and has no pool; `deployment_wakeup*` describes the work itself |
| `reactor_netty_bytebuf_allocator_*` | State of Netty's pooled buffer allocator, which Rust does not use |
| `reactor_netty_eventloop_pending_tasks` | Tokio reports the local queue depth only in builds with `tokio_unstable`. The stable `global_queue_depth` leaves out tasks woken on the runtime thread, so it would read near zero under load |
| `system_cpu_usage` outside Linux | Read from `/proc/stat` or the cgroup. Other systems only run development builds |

## Declaring a metric

A component that writes metrics implements `MetricSource`: it declares its
families (`nanofaas_core_api::metrics::Family`: Micrometer name, exported name,
type, level) next to the code that reads their values, and writes the samples by
name. `AppState` composes the list of sources; the endpoint walks it. A sample
without a declared family, or a family written by two sources, fails the debug
build at the first scrape.

## Choosing metrics

The Spring settings used with Java have the same effect, from the command line
or the environment:

| Setting | Effect |
| --- | --- |
| `management.endpoint.prometheus.enabled=false` | `/actuator/prometheus` answers 404 |
| `management.prometheus.metrics.export.enabled=false` | Same |
| `management.endpoints.web.exposure.include`, `.exclude` | Select `health`, `prometheus` or `*`. An empty include leaves only health |
| `management.metrics.enable.<meter>=true` or `=false` | Shows or hides a meter whatever the profile. The most specific setting wins |
| `management.metrics.enable.all=false` | Hides every meter that no other setting names. `all=true` changes nothing |

`<meter>` is the Micrometer name. Dotted meters such as `http.server.requests` or
`process.cpu.usage` can be switched by prefix (`http`, `process.cpu`). Meters named
with underscores match only by their whole name, for example
`--management.metrics.enable[execution_store_size]=false`; an environment name
cannot express them, because Spring reads each underscore as a dot.

Buckets follow the profile, not these settings: a timer shown in `basic` has its
count, sum and maximum. The three detailed function timers (queue wait,
initialization, completion) are kept only when at least one is shown.

`management.endpoint.prometheus.access` is refused at startup, as in Java, and so
is a request to expose an endpoint this server does not have. When nothing can
read the inbound HTTP families, exchanges are not measured. The autoscaler and
the concurrency governor keep their own measurements whatever is switched off, as
in Java.

The Kubernetes HPA reads `function_queue_depth`, `function_inFlight` and
`function_dispatch_total` from Prometheus. When a function scales on one that is
hidden, or that the build does not record, the control plane logs a warning at
its registration, at every change and at startup.

On the release build, the added recording costs 0.8 µs of CPU per synchronous
invocation (34.2 to 35.0 µs) and 1.2 µs on the cheapest `GET` (6.7 to 7.9 µs).

Local integration tests in `platform/control-plane/core/metrics/tests/observability.rs`
passed: dumping with both requested ports occupied, startup validation including
the persistent default and ambiguous volatile/path rejection, management
route isolation/basic profile, real upstream-gated invocation counters before
and after completion, and a scrape that observes expired retention without
performing cleanup itself. These tests establish instrumentation behavior, not memory
footprint or complete lifecycle correctness.

```bash
cargo test -p nanofaas-control-plane --locked --test observability
cargo run -p nanofaas-control-plane --locked -- \
  --experimental-in-memory --metrics-profile soak --dump-config
```

Java metric definitions are pinned in the contract source manifest through
`SoakMetricsConfiguration.java` and `ExecutionStore.java`.

## The last ten minutes over HTTP

`nanofaas.metrics.keep` lists the metrics to keep, under the names Prometheus gets.
Every five seconds `metric_sampler` reads them from the sources that write them, shown
to Prometheus or not, and `metric_history` holds the last ten minutes. With an empty
list, the default, nothing is kept; the same task then runs only for the
[usage of functions](#cpu-and-memory-of-functions), when Prometheus is shown it. At most
5000 series are kept, and the log says when there are more.

`GET /v1/metrics?name=function_success_total&function=echo&period=5m&step=15s` answers
as Java does: rows of one step each, from the oldest. A counter gives its increase in
the row and any other metric its last reading; `null` is unknown. `generation` is the
version of the function and `configurationChanged` tells that the version, the limits,
the image, the environment or the concurrency settings changed inside the row. The CLI
command is `nanofaas control-plane metrics --name <metric> --label function=echo`.

Every parameter that is not `name`, `period` or `step` is a label. The series with exactly
these labels answers; otherwise the only one that has them among its own. When several do,
the answer is 400 and names the labels to add; `function` must be given even when there is
only one function. A name without such a series gives `null`, and the answer is 404 when no
name has one.

A reading that comes more than 750 ms after its time is left out, and so is an increase
between two versions of a function. The usage of functions may become known up to half a
minute later: until then the rows stop before it, so a row never changes.

## CPU and memory of functions

`function_usage` publishes what the replicas of a managed function use, with the names,
labels and rules of Java. All six metrics are `advanced`:

| Metric | Meaning |
|---|---|
| `function_cpu_seconds_total{function}` | CPU time used by all replicas, also by those already gone |
| `function_memory_working_set_bytes{function}` | Memory in use, without the file cache the kernel can drop |
| `function_memory_working_set_max_bytes{function}` | The same, for the replica that uses most |
| `function_replicas_measured{function}` | Replicas that were read |
| `function_cpu_limit_cores{function}` | CPU limit of one replica, absent when there is none |
| `function_memory_limit_bytes{function}` | Memory limit of one replica, absent when there is none |

`metric_sampler` asks the provider every 15 seconds, four functions at a time, and only
when at least one of the six is shown to Prometheus or listed in `nanofaas.metrics.keep`.
A `step` of `GET /v1/metrics` with one of these names is therefore a multiple of 15
seconds. When a replica cannot be read, memory becomes `NaN` and the CPU counter stays
where it was; the next complete reading includes what was missed. The log names the reason
once.

CPU counts from the first reading of a function after the control plane started. What its
replicas had used before is left out, so a restart does not look like a peak. A replica
that appears later counts in full.

Every provider reports them, as in Java:

| Provider | Where the numbers come from | What it needs |
|---|---|---|
| `container-deployment-provider`, Docker | The API of Docker, through a Unix socket. With the command-line adapter `docker context inspect` says which one | Nothing |
| `container-deployment-provider`, Podman | The cgroup of each container | The control plane on the same machine, not inside a container, and cgroup version 2. Without root also systemd, or the containers have no cgroup of their own |
| `containerd-deployment-provider` | containerd | cgroup version 2 |
| `k8s-deployment-provider` | The kubelet of each node, port 10250 | `get` on `nodes/metrics` for the whole cluster, and kubelets whose certificate is signed by its authority |

`usage_timeline` works out what a function had used at each multiple of 15 seconds, on the
line between the measurements before and after it. Docker, Podman and containerd measure when
they are asked, so the value is known at once. A kubelet answers with its last measurement,
which can be 20 seconds old, so on Kubernetes the value is known one or two readings later;
after half a minute it is given up and the row is `null`. That is also what happens when the
clocks of a node and of the control plane are more than half a minute apart.

`scripts/function_usage_check.py` of the Java repository compares them with the cgroup of a
real container, for either server and any provider:

```bash
python3 ../nanofaas/scripts/function_usage_check.py -- \
  target/debug/nanofaas-control-plane --nanofaas.container-local.runtime-adapter=docker
```

## Two readings of a counter

`nanofaas_core_api::metrics` says once what happened between two readings, for the modules
that decide on it and for the rows of `GET /v1/metrics`. The answer is `None` when nobody
knows: there is no earlier reading, it is of another version of the function, a counter
went down or no time passed. When nothing happened the rate is zero and there is no mean.

A module that does not know leaves things as they are:

- `autoscaler` removes no replica in that cycle and in the 60 seconds after it, publishes no
  `function_scaling_*` value and restarts the scale-to-zero window. A metric that is known can
  still ask for more replicas.
- `concurrency-control` keeps the limit. `ADAPTIVE_PER_POD` therefore starts from the second
  cycle; it used to take the mean since the function was registered as its first one.

This is what a restart under load needs. The first cycle used to read zero requests a second
and remove the replicas of a busy function; the 60 seconds are for callers that come back after
the second one. `queue_depth` and `in_flight` are always known, so a function that scales only on
them can still lose replicas in the first cycle after a restart.
