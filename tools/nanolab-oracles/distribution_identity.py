"""Probe control-plane identity using NanoLab's real single-platform recipe reader."""
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from nanolab.tasks.recipes.workflow import read_distribution


with TemporaryDirectory() as root:
    recipe = Path(root) / 'recipe.yaml'
    recipe.write_text('''name: rust-port-probe
controlPlane:
  build: {mode: jvm}
  container: {image: control-plane}
  modules: []
''')
    report = Path(root) / 'distribution.json'
    component = {
        'kind': 'control-plane', 'name': 'control-plane', 'sdk': 'java', 'mode': 'jvm',
        'image': {'reference': 'nanofaas/rust-port-probe/control-plane:local',
                  'id': 'sha256:' + 'a' * 64, 'status': 'built'},
    }
    distribution = {
        'schemaVersion': 2, 'recipe': {'sha256': sha256(recipe.read_bytes()).hexdigest()},
        'tag': 'local', 'modules': [], 'components': [component],
    }

    def read_report():
        report.write_text(json.dumps(distribution))
        return read_distribution(report, recipe=recipe, tag='local', published=False)

    assert read_report().control_plane().sdk == 'java'
    print('javaIdentityAccepted=true')
    component['sdk'] = 'rust'
    try:
        read_report()
    except ValueError as exc:
        assert str(exc) == 'Recipe distribution components differ from recipe', str(exc)
        print('rustIdentityRejected=true')
    else:
        raise AssertionError('NanoLab unexpectedly accepted a Rust control-plane identity')
