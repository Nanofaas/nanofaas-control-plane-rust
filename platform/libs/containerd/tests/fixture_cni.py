"""Attach or release the disposable task network in the test namespace."""

import json
import os
import subprocess
import sys
from pathlib import Path


action, root = sys.argv[1:]
directory = Path(root)
plugins = Path(os.environ["NANOFAAS_NATIVE_CNI"])
cache = directory / "cni-result.json"
chain = (
    {
        "type": "bridge", "bridge": "nanofaas0", "isGateway": True, "ipMasq": True,
        "ipam": {
            "type": "host-local", "dataDir": str(directory / "ipam"),
            "ranges": [[{"subnet": "10.90.10.0/24"}]],
        },
    },
    {"type": "firewall"},
    {"type": "loopback"},
)


def call(command, plugin, result):
    config = {"cniVersion": "1.0.0", "name": "nanofaas-test", **plugin}
    if result is not None:
        config["prevResult"] = result
    args = os.environ | {
        "CNI_CONTAINERID": "native-task-example-r1",
        "CNI_NETNS": os.environ["NANOFAAS_NATIVE_NETNS"],
        "CNI_IFNAME": "eth0",
        "CNI_PATH": str(plugins),
        "CNI_COMMAND": command,
    }
    response = subprocess.run(
        [str(plugins / plugin["type"])],
        env=args, input=json.dumps(config), capture_output=True, text=True, timeout=5,
    )
    if response.returncode:
        raise RuntimeError(f'{plugin["type"]} {command}: {response.stdout} {response.stderr}')
    return json.loads(response.stdout) if command == "ADD" else None


if action == "configure":
    (directory / "cni-config" / "10-nanofaas.conflist").write_text(json.dumps({
        "cniVersion": "1.0.0",
        "name": "nanofaas-test",
        "plugins": chain,
    }))
elif action == "add":
    result = None
    for plugin in chain:
        result = call("ADD", plugin, result)
        cache.write_text(json.dumps(result))
    address = result["ips"][0]["address"]
    assert address == "10.90.10.2/24", address
    print(f"CNI task address {address}")
elif action == "del":
    result = json.loads(cache.read_text()) if cache.exists() else None
    errors = []
    for plugin in reversed(chain):
        try:
            call("DEL", plugin, result)
        except (RuntimeError, subprocess.TimeoutExpired) as error:
            errors.append(str(error))
    if errors:
        raise RuntimeError("\n".join(errors))
    assert not (directory / "ipam" / "nanofaas-test" / "10.90.10.2").exists()
else:
    raise ValueError(action)
