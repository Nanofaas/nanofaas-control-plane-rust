#!/usr/bin/env python3
"""Replay pinned timer/profile dependency semantics using cached JARs only."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess


def digest(data):
    return hashlib.sha256(data).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--java-repo', type=Path, required=True)
    parser.add_argument('--jdk', type=Path, required=True)
    parser.add_argument('--dependency-cache', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True, help='new output directory')
    args = parser.parse_args()
    here = Path(__file__).resolve().parent
    manifest = json.loads((here / 'provenance.json').read_text())
    jars = []
    for dependency in manifest['dependencies']:
        candidate = args.dependency_cache / dependency['file']
        if not candidate.is_file():
            candidate = args.dependency_cache.parent / dependency['file']
        assert digest(candidate.read_bytes()) == dependency['sha256'], candidate
        jars.append(str(candidate.resolve()))
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    classes = output / 'classes'
    classes.mkdir()
    sources = []
    for source in manifest['sources']:
        raw = subprocess.check_output(['git', '-C', str(args.java_repo.resolve()),
                                       'show', manifest['baseline'] + ':' + source['path']])
        assert digest(raw) == source['sha256'], source['path']
        target = output / Path(source['path']).name
        target.write_bytes(raw)
        sources.append(str(target))
    for name, expected in manifest['drivers'].items():
        raw = (here / name).read_bytes()
        assert digest(raw) == expected, name
        target = output / name
        target.write_bytes(raw)
        sources.append(str(target))
    subprocess.run([str(args.jdk / 'bin/javac'), '-J-Xmx128m', '-sourcepath', '',
                    '-cp', ':'.join(jars), '-d', str(classes), *sources], check=True)
    for driver, result in [('TimerSemanticsProbe', 'results.tsv'), ('MaxWindowProbe', 'max-window.tsv'), ('OverflowProbe', 'overflow.tsv'), ('ConstructionPhaseProbe', 'construction-phase.tsv'), ('HistogramSnapshotProbe', 'histogram-snapshot.tsv')]:
        expected = (here / result).read_bytes()
        assert digest(expected) == manifest['results'][result], result
        with (output / result).open('wb') as stream:
            subprocess.run([str(args.jdk / 'bin/java'), '-Xmx128m', '-XX:ActiveProcessorCount=2',
                            '-cp', ':'.join([str(classes), *jars]),
                            'it.unimib.datai.nanofaas.controlplane.config.' + driver],
                           stdout=stream, check=True)
        observed = (output / result).read_bytes()
        assert observed == expected, result
        print(json.dumps({'result': result, 'rows': len(observed.splitlines()), 'sha256': digest(observed)}))


if __name__ == '__main__':
    main()
