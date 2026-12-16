# Original Java concurrency budget allocation

Fifteen sequential observations execute two unchanged production classes from
Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`:
`ConcurrencyDemand` and `ConcurrencyBudgetAllocator`. No stand-ins, external
JARs, Spring context, provider, HTTP server or Rust implementation participates.
The driver sorts result-map keys for deterministic output; it preserves demand
input order, which affects indivisible remainder allocation.

Cases cover ample/contended budgets, weighted redistribution, modest demands,
floors exceeding budget, zero/negative budgets, demand normalization, and
reversed input order. For budget 11 with three equal demands, input a/b/c yields
4/4/3; input c/b/a yields a=3, b=4, c=4. Floors remain granted even when they
exceed the budget, as the original algorithm deliberately specifies.

The NaN/infinite-weight rows call the production record constructor directly.
NaN normalizes to weight 1; positive infinity survives that constructor and the
sample allocation leaves budget unused. These are library-level observations:
public API/configuration reachability has **not** been established here, so this
fixture does not assert an externally reachable product defect.

## Replay

Requires Git and a compatible JDK; measured with Temurin 25.0.5.1+2. The runner
extracts source through `git show`, validates source/driver/fixture SHA-256,
compiles in a new output directory with an empty sourcepath, runs the driver and
compares the output byte-for-byte. It never writes to the Java checkout.

```sh
python3 -I tools/java-oracles/concurrency-budget-allocation/run.py \
  --java-repo "$JAVA_REPO" --jdk /path/to/jdk \
  --output /tmp/nanofaas-budget-allocation-replay
```

The output path must not already exist. Provenance and exact expected results
are in `provenance.json` and `results.tsv`. This is preparation for the module
port, not evidence that concurrency-control is integrated or accepted.
