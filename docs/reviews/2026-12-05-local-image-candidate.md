# Local control-plane image packaging candidate

The first DeepSeek candidate was exercised as a frozen script with SHA-256
`11d29c81c3a43abf371c7bc55c0587361944d7dc5b8f6a9aee919973711e65bd`.
The input was the core release from `2f9652d`. Docker Engine 20.10.24 ran
in isolated local user, mount, PID and network namespaces.

The candidate produced a 9,960,448-byte Docker archive. Its size, SHA-256,
module list and source identity matched the package report and the input
manifest. A subsequent `docker load` restored the reported image ID after
confirming that packaging had removed it from the daemon. The loaded
container returned 200 from health and function listing, carried the exact
input executable, and exited with code 0 on stop. An existing output was
refused and its report was preserved. An executable with different bytes
from its manifest was rejected with no final output. The disposable daemon
was empty after cleanup.

The same frozen script also packaged and reloaded the two combined
release profiles, each with nine optional modules. The Docker profile
from `bb2b82e` produced a 15,766,528-byte archive and started with the
isolated daemon socket mounted and the Engine API adapter selected.
The first startup without that socket failed. The Kubernetes profile from
`2debe3a` produced a 23,897,088-byte archive and started locally without
configuring a cluster. Both preserved the manifest's exact module list
and executable, answered health and function listing, and stopped
cleanly. These runs exercise package assembly and startup. Backend
deployment lifecycles have separate acceptance evidence.

Two concurrent invocations targeted the same new output directory. One
published the archive and report, the other failed at publication, and
the daemon retained only the image that had been loaded before the test.
The losing invocation left neither an image nor a staging directory.
Repeat this check after changes to publication or cleanup.

## Accepted local packaging

The integrated revision hashes the private executable copy before Docker
access and uses that copy both for library discovery and for the image.
The smoke command shares the production packager and keeps its two inputs.
On Engine 20.10.24, reload restored the reported ID, health and function
listing returned 200, the executable matched byte for byte, and shutdown
returned 0. The failure fixture rejected a bad artifact and preserved an
existing destination without invoking Docker. The concurrency check passed
again with one publisher, the pre-existing Docker image preserved, and all
temporary images and staging directories removed. Independent round trips
with the final packager passed for core, the combined Docker profile with
its Engine API socket, and the combined Kubernetes profile without a cluster.
In all three, the report hashes matched, the binary survived reload unchanged,
shutdown returned 0, and the disposable daemon was empty after cleanup.
This accepts the local control-plane image command. Recipe SDK packaging and compatibility with
the NanoLab distribution reader remain separate deliverables.
