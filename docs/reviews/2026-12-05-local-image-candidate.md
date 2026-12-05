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

## Acceptance findings

- **Blocking, artifact identity.** The script hashes the input file, then
  opens that path again when staging the image. An artifact replacement
  between those operations could cause the report to describe different
  bytes from the image. Copy the executable into invocation-owned staging,
  hash that snapshot against the manifest before contacting Docker, and use
  the same snapshot for its library discovery and image contents.
- **Blocking, duplicate builder.** At the time of this review the original
  smoke script and the candidate both assemble the root filesystem and
  write an archive. There should be one builder. The smoke check should
  exercise the produced archive after the original image has been removed.
- The candidate labels its temporary image to establish cleanup ownership
  and records a local Docker image ID. Retain the local scope and identity
  on the next pass. The NanoLab distribution reader has its own acceptance
  requirements.

Repeat the local load/run check on the revised script and verify the
failure paths at its final publication boundary. This review concerns the
candidate and does not accept a packaging release.
