"""Reproduce overlapping status requests with the original Java initiator."""
from pathlib import Path
import subprocess
import sys
import tempfile

BASELINE = "8a681ff4a83badd28f8350f68f227737e8cb5ce8"
ONE_SHOT = "platform/modules/offload/src/main/java/it/unimib/datai/nanofaas/modules/offload/oneshot/"
PEERS = "platform/libs/p2p-api/src/main/java/it/unimib/datai/nanofaas/p2papi/"


def main(repo, classpath):
    upstream = [
        ONE_SHOT + "api/LogicalEpochInitiator.java",
        ONE_SHOT + "coordination/EpochTiming.java",
        *(PEERS + name + ".java" for name in (
            "PeerTransport", "PeerEndpoint", "PeerReceiver", "PeerSubscription"
        )),
    ]
    with tempfile.TemporaryDirectory() as output:
        files = [Path(__file__).with_name("StatusOverlap.java")]
        for path in upstream:
            source = subprocess.check_output(["git", "-C", repo, "show", f"{BASELINE}:{path}"])
            target = Path(output, Path(path).name)
            target.write_bytes(source)
            files.append(target)
        subprocess.run(["javac", "-cp", classpath, "-d", output, *files], check=True)
        subprocess.run([
            "java", "-cp", f"{output}:{classpath}",
            "it.unimib.datai.nanofaas.modules.offload.oneshot.api.StatusOverlap",
        ], check=True)


if __name__ == "__main__":
    main(*sys.argv[1:])
