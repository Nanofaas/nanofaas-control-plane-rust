# Sync admission controller component oracle

The 26 observations execute six unchanged production sources from the pinned
Java baseline: controller, result, wait estimator, config source, defaults and
reject-reason enum. There are **no stand-ins or external JARs**. A fixed source
and the real estimator are driven sequentially by the authored probe.

The matrix crosses admission filtering on/off with max wait 0/0.9/1/1.1 seconds
and depths 0/1/2 at cap 2. Two additional observations set the module-enabled
flag false. It establishes:

- Depth rejects at `depth >= cap` before estimated-wait filtering, even with
  admission filtering disabled.
- Enabled filtering and zero max wait reject even at empty depth.
- Fractional 0.9 seconds is not truncated to zero; equality at one second is
  admitted because rejection uses a strict greater-than comparison.
- The controller itself does not inspect module-enabled; that gate belongs to
  the gateway, which this probe does **not** execute.

This prepares queue-plan Task 5. No gateway, Spring binding/validation, runtime
switch, concurrent race, HTTP or native implementation is verified. In particular,
a programmatic config value exercised here is not evidence that every public
configuration path accepts it. The separate `sync-wait-estimator` oracle covers
22 estimator observations.

## Reproduction

Use JDK 25 (recorded: Temurin 25.0.5.1+2), available as `java` and `javac` on PATH,
and run from the Rust repository root:

```sh
python3 - <<'PY'
import hashlib, json, os, shutil, subprocess, tempfile
from pathlib import Path
fixture = Path('tools/java-oracles/sync-admission')
manifest = json.loads((fixture / 'provenance.json').read_text())
work = Path(tempfile.mkdtemp(prefix='nanofaas-sync-admission-'))
(work / 'classes').mkdir()
for item in manifest['sources']:
    data = subprocess.check_output(['git', '-C', os.environ['JAVA_REPO'], 'show',
                                    manifest['baseline'] + ':' + item['path']])
    assert hashlib.sha256(data).hexdigest() == item['sha256']
    (work / Path(item['path']).name).write_bytes(data)
driver = fixture / 'SyncAdmissionRootProbe.java'
assert hashlib.sha256(driver.read_bytes()).hexdigest() == manifest['driverSha256']
shutil.copyfile(driver, work / driver.name)
subprocess.run(['javac', '-J-Xmx128m', '-J-XX:ActiveProcessorCount=2',
                '-sourcepath', '', '-d', str(work / 'classes'),
                *map(str, sorted(work.glob('*.java')))], check=True)
actual = subprocess.check_output(['java', '-Xmx32m', '-XX:ActiveProcessorCount=2',
                                  '-cp', str(work / 'classes'), 'SyncAdmissionRootProbe'])
expected = (fixture / 'results.tsv').read_bytes()
assert hashlib.sha256(expected).hexdigest() == manifest['resultsSha256']
assert actual == expected
(work / 'results.tsv').write_bytes(actual)
print('PASS: 26 observations reproduced byte-for-byte; sources verified;', work)
PY
```

Only the driver, observations and provenance are vendored. Original project
sources are read with `git show`, preserving the Java checkout unchanged.
