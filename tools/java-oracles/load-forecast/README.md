# Original concurrency-control load forecast

Seventeen sequential observations execute the unchanged package-private
`LoadForecast` class from Java baseline
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205`. This is the damped Holt calculation
inside concurrency-control, **not** the separate forecasting/WASM module.
There are no stand-ins, external JARs, timers, provider or runtime integration.

Cases cover first/stable observations, a rising rate, a peak, falling/idle load,
recovery after the returned forecast reached zero, function isolation and reset.
The zero floor applies to the returned forecast; internal trend/level continue
to evolve. The recovery case distinguishes that behavior from resetting state
whenever the output is clamped to zero.

```sh
python3 -I tools/java-oracles/load-forecast/run.py \
  --java-repo "$JAVA_REPO" --jdk /path/to/jdk \
  --output /tmp/nanofaas-load-forecast-replay
```

Use a new output directory. The runner validates source/driver/fixture SHA-256,
extracts pinned source through `git show`, compiles with an empty sourcepath and
requires byte-identical output. Measured locally with Temurin 25.0.5.1+2. No Java
checkout files are changed. This does not claim a Rust controller is integrated.
