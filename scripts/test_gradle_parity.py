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

import yaml


ROOT = Path(__file__).resolve().parents[1]
XTASK = ['cargo', 'run', '--locked', '-p', 'xtask', '--']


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

    def test_local_recipes(self):
        offload = ['build-metadata', 'container-deployment-provider', 'forecasting',
                   'offload', 'p2p-discovery']
        expected = {
            'cli-core': [],
            'cli-admin': ['async-queue', 'runtime-config', 'sync-queue'],
            'cli-offload': offload,
            'core': [],
            'containerd': ['containerd-deployment-provider'],
            'docker-one-shot': offload,
            'external-queue': ['redis-queue', 'autoscaler'],
            'forecasting-wasm': ['forecasting', 'forecasting-wasm', 'runtime-config'],
            'kubernetes-autoscaler': ['autoscaler', 'k8s-deployment-provider', 'sync-queue'],
            'p2p-discovery': ['p2p-discovery'],
        }
        names = {'core': 'core-edge', 'external-queue': 'external-queue-demo'}
        for key, modules in expected.items():
            with self.subTest(recipe=key):
                path = ROOT / 'recipes' / f'{key}.yaml'
                recipe = yaml.safe_load(path.read_text())
                self.assertEqual(recipe['schemaVersion'], 3)
                self.assertNotIn('kind', recipe)
                self.assertEqual(recipe['name'], names.get(key, key))
                cli = key.startswith('cli-')
                profile = 'dev' if cli or key == 'external-queue' else 'release'
                plane = recipe['controlPlane']
                self.assertEqual(plane['build'], {'mode': 'rust', 'profile': profile})
                self.assertEqual(recipe.get('cli'), {'build': {'mode': 'rust'}} if cli else None)
                entries = plane['modules']
                if key == 'external-queue':
                    self.assertEqual(entries, [
                        {'id': name, 'path': f'../tests/external/{name}',
                         'package': package, 'version': '0.1.0'}
                        for name, package in zip(modules, ['nanofaas-redis-queue',
                                                           'nanofaas-external-autoscaler'])
                    ])
                    entries = [entry['id'] for entry in entries]
                self.assertCountEqual(entries, modules)
                subprocess.run(['./gradlew', '--console=plain', 'validateRecipe',
                                f'-Precipe={path}'], cwd=ROOT, check=True)

    def invoke(self, entry, command, recipe, output, *, selector=None, success=True):
        if entry == 'gradle':
            task = {'assemble': 'assembleRecipe', 'cli': 'assembleRecipeCli'}[command]
            prop = 'recipeCliOutput' if command == 'cli' else 'recipeOutput'
            args = ['./gradlew', '--console=plain', task, f'-Precipe={recipe}', f'-P{prop}={output}']
        else:
            args = [*XTASK, 'build', '--verify', selector, '--output', output]
            if command == 'cli':
                args.extend(['--cli', '--profile', 'dev'])
        # A fresh CLI compilation directory makes accidental server builds observable.
        cache = self.work / f'cargo-{command}'
        # Debug symbols can embed transient source paths and object names on macOS.
        # Apply the same profile to both entry points, scoped to this comparison.
        env = dict(os.environ, CARGO_TARGET_DIR=str(cache), CARGO_INCREMENTAL='0',
                   CARGO_PROFILE_DEV_DEBUG='0', CARGO_PROFILE_TEST_DEBUG='0')
        run = subprocess.run(args, cwd=ROOT, env=env, text=True,
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        if success:
            self.assertEqual(run.returncode, 0, run.stdout)
        else:
            self.assertNotEqual(run.returncode, 0, run.stdout)
        return run.stdout

    def compare(self, name, command, modules, *, selector=None, recipe=None):
        cli = command == 'cli'
        binary = 'nanofaas' if cli else 'nanofaas-control-plane'
        manifests = []
        for entry in ['gradle', 'selector']:
            output = self.work / f'{name}-{entry}'
            log = self.invoke(entry, command, recipe or f'recipes/{name}.yaml', output,
                              selector=selector)
            self.assertIn(f'Verification: {"nanofaas-cli" if cli else binary} [', log)
            if entry == 'gradle':
                report = json.loads((output / 'distribution.json').read_text())
                self.assertEqual(report['schemaVersion'], 2)
                component, = report['components']
                self.assertEqual(component['kind'], 'cli' if cli else 'control-plane')
                output /= component['artifact']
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
        for manifest in manifests[1:]:
            self.assertEqual(manifests[0], manifest)

    def test_core_cli(self):
        self.compare('cli-core', 'cli', [], selector='--preset=core')

    def test_admin_cli(self):
        modules = ['async-queue', 'runtime-config', 'sync-queue']
        self.compare('cli-admin', 'cli', modules, selector='--modules=' + ','.join(modules))

    def test_offload_cli(self):
        modules = ['build-metadata', 'container-deployment-provider', 'forecasting',
                   'offload', 'p2p-discovery']
        self.compare('cli-offload', 'cli', modules, selector='--modules=' + ','.join(modules))

    def test_external_cli(self):
        origin = ROOT / 'tests/external/redis-queue'
        source = {
            'id': 'redis-queue',
            'package': 'nanofaas-redis-queue', 'version': '0.1.0',
        }
        sources_file = self.work / 'module-sources.json'
        sources_file.write_text(json.dumps([{**source, 'path': str(origin)}]))
        recipe = self.work / 'external-cli.yaml'
        modules = [{**source, 'path': os.path.relpath(origin, recipe.parent)}]
        recipe.write_text(yaml.safe_dump({
            'schemaVersion': 3, 'name': 'external-cli',
            'controlPlane': {'modules': modules, 'build': {'mode': 'rust', 'profile': 'dev'}},
            'cli': {'build': {'mode': 'rust'}},
        }))
        self.compare('external-cli', 'cli', [f'redis-queue@{origin.resolve()}'],
                     selector=f'--module-sources-file={sources_file}', recipe=recipe)

    def test_invalid(self):
        recipe = self.work / 'invalid.yaml'
        base = (ROOT / 'recipes/cli-core.yaml').read_text()
        for contents, error in [
            ('kind: nanofaas-rust\nschemaVersion: 1\nname: native\n'
             'controlPlane: {profile: dev, modules: []}\n', 'Only schemaVersion: 3'),
            (base.replace('[]', '[unknown-module]'), 'unknown-module'),
            (base.replace('[]', '[forecasting-wasm]'), 'requires'),
            (base.replace('[]', '[async-queue, async-queue]'),
             'controlPlane.modules: must have only unique items in the array'),
        ]:
            with self.subTest(error=error):
                recipe.write_text(contents)
                output = self.work / 'invalid'
                log = self.invoke('gradle', 'cli', recipe, output, success=False)
                self.assertIn(error, log)
                self.assertFalse(any(output.rglob('artifact-manifest.json')))
                self.assertFalse((output / 'distribution.json').exists())

    def test_server(self):
        self.compare('core', 'assemble', [], selector='--preset=core')


if __name__ == '__main__':
    unittest.main(verbosity=2)
