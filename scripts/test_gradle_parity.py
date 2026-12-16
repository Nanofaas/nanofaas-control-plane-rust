"""Compare Gradle and xtask builds in a clean checkout.

Set ORG_GRADLE_PROJECT_nanofaasPluginDir to also load a local settings plugin.
"""

import hashlib
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
XTASK = ['cargo', 'run', '--locked', '-p', 'xtask', '--', 'recipe']


def digest(path):
    with path.open('rb') as binary:
        return hashlib.file_digest(binary, 'sha256').hexdigest()


class GradleParity(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not (ROOT / 'gradlew').is_file():
            raise AssertionError('The Rust checkout must provide its own Gradle wrapper')
        target = ROOT / 'target'
        target.mkdir(exist_ok=True)
        cls.scratch = tempfile.TemporaryDirectory(dir=target, prefix='gradle-parity-')
        cls.addClassCleanup(cls.scratch.cleanup)
        cls.work = Path(cls.scratch.name)
        cls.revision = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
        compiler = subprocess.check_output(['rustc', '-vV'], cwd=ROOT, text=True)
        cls.target = next(line.split()[1] for line in compiler.splitlines() if line.startswith('host: '))

    def invoke(self, entry, command, recipe, output, *, success=True):
        if entry == 'gradle':
            task = {'assemble': 'assembleRecipe', 'cli': 'assembleRecipeCli'}[command]
            args = ['./gradlew', '--console=plain', task, f'-Precipe={recipe}',
                    f'-PnanofaasRecipeOutput={output}']
        else:
            args = [*XTASK, command, '--recipe', recipe, '--output', output]
        # A fresh CLI compilation directory makes accidental server builds observable.
        cache = self.work / f'cargo-{command}'
        env = dict(os.environ, CARGO_TARGET_DIR=str(cache))
        run = subprocess.run(args, cwd=ROOT, env=env, text=True,
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        if success:
            self.assertEqual(run.returncode, 0, run.stdout)
        else:
            self.assertNotEqual(run.returncode, 0, run.stdout)
        return run.stdout

    def compare(self, name, command, modules):
        cli = command == 'cli'
        binary = 'nanofaas' if cli else 'nanofaas-control-plane'
        manifests = []
        for entry in ['gradle', 'xtask']:
            output = self.work / f'{name}-{entry}'
            log = self.invoke(entry, command, f'recipes/{name}.yaml', output)
            self.assertIn(f'Verification: {"nanofaas-cli" if cli else binary} [', log)
            self.assertEqual({file.name for file in output.iterdir()},
                             {binary, 'artifact-manifest.json'})
            manifest = json.loads((output / 'artifact-manifest.json').read_text())
            self.assertEqual(manifest['sourceCommit'], self.revision)
            self.assertEqual(manifest['lockfileSha256'], digest(ROOT / 'Cargo.lock'))
            self.assertEqual(manifest['binarySha256'], digest(output / binary))
            self.assertEqual(manifest['target'], self.target)
            self.assertEqual(manifest['profile'], 'dev' if cli else 'release')
            self.assertEqual(manifest['modules' if cli else 'effectiveModules'], modules)
            if cli:
                self.assertEqual(manifest['artifact'], 'cli')
                self.assertFalse(any((self.work / 'cargo-cli').rglob('nanofaas-control-plane')))
            manifests.append(manifest)
        self.assertEqual(manifests[0], manifests[1])

    def test_core_cli(self):
        self.compare('cli-core', 'cli', [])

    def test_offload_cli(self):
        self.compare('cli-offload', 'cli', ['build-metadata', 'container-deployment-provider',
                                             'forecasting', 'offload', 'p2p-discovery'])

    def test_invalid(self):
        recipe = self.work / 'invalid.yaml'
        recipe.write_text((ROOT / 'recipes/cli-core.yaml').read_text().replace('[]', '[unknown-module]'))
        for entry in ['gradle', 'xtask']:
            output = self.work / f'invalid-{entry}'
            log = self.invoke(entry, 'cli', recipe, output, success=False)
            self.assertIn('unknown-module', log)
            self.assertFalse(output.exists())

    def test_server(self):
        self.compare('core', 'assemble', [])


if __name__ == '__main__':
    unittest.main(verbosity=2)
