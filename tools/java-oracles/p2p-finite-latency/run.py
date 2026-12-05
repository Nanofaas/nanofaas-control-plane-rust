"""Reproduce the P2P settings round trip using the upstream Java classes."""
from pathlib import Path
import os
import subprocess
import sys
import tempfile

BASELINE = "8a681ff4a83badd28f8350f68f227737e8cb5ce8"
PACKAGE = "it.unimib.datai.nanofaas.modules.p2pdiscovery"
SOURCE = "platform/modules/p2p-discovery/src/main/java/" + PACKAGE.replace(".", "/")


def main(repo, classpath):
    with tempfile.TemporaryDirectory() as output:
        files = [Path(__file__).with_name("Probe.java")]
        for name in ("P2pSettings", "P2pStateFile", "P2pFile", "PeerMode"):
            path = Path(output, f"{name}.java")
            path.write_bytes(subprocess.check_output(
                ["git", "-C", repo, "show", f"{BASELINE}:{SOURCE}/{name}.java"]
            ))
            files.append(path)
        subprocess.run(["javac", "-cp", classpath, "-d", output, *files], check=True)
        subprocess.run(["java", "-cp", output + os.pathsep + classpath, f"{PACKAGE}.Probe"], check=True)


if __name__ == "__main__":
    main(*sys.argv[1:])
