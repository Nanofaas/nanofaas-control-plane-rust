#!/usr/bin/env python3
"""Replay the original metrics/profile/sync exporter probe with cached JARs."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess


def digest(data):
    return hashlib.sha256(data).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--java-repo', type=Path, required=True)
    parser.add_argument('--jdk', type=Path, required=True)
    parser.add_argument('--dependency-cache', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True,
                        help='new directory for extracted sources/classes/results')
    parser.add_argument('--record', action='store_true',
                        help='write the observed results into the probe directory')
    args = parser.parse_args()

    here = Path(__file__).resolve().parent
    manifest = json.loads((here / 'provenance.json').read_text())
    driver = (here / 'OriginalMetricsProbe.java').read_bytes()
    assert digest(driver) == manifest['driverSha256'], 'driver hash mismatch'
    expected = None
    if not args.record:
        expected = (here / 'results.tsv').read_bytes()
        assert digest(expected) == manifest['resultsSha256'], 'recorded results hash mismatch'

    jars = []
    for dependency in manifest['dependencies']:
        candidate = args.dependency_cache / dependency['file']
        if not candidate.is_file():
            candidate = args.dependency_cache.parent / dependency['file']
        raw = candidate.resolve(strict=True).read_bytes()
        assert digest(raw) == dependency['sha256'], candidate
        jars.append(str(candidate.resolve()))

    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    sources = output / 'sources'
    classes = output / 'classes'
    classes.mkdir()

    source_files = []
    for item in manifest['unchangedProductionSources']:
        raw = subprocess.check_output(
            ['git', '-C', str(args.java_repo), 'show',
             manifest['baseline'] + ':' + item['source']])
        assert digest(raw) == item['sha256'], item['source']
        tail = item['source'].split('src/main/java/', 1)[1]
        target = sources / tail
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(raw)
        source_files.append(str(target))

    for item in manifest['standIns']:
        raw = (here / item['source']).read_bytes()
        assert digest(raw) == item['sha256'], item['source']
        target = sources / item['source'].split('standins/', 1)[1]
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(raw)
        source_files.append(str(target))

    driver_target = sources / 'it/unimib/datai/nanofaas/controlplane/config/OriginalMetricsProbe.java'
    driver_target.parent.mkdir(parents=True, exist_ok=True)
    driver_target.write_bytes(driver)
    source_files.append(str(driver_target))

    classpath = os.pathsep.join(jars)
    subprocess.run(
        [str(args.jdk / 'bin/javac'), '-J-Xmx128m', '-J-XX:ActiveProcessorCount=2',
         '-sourcepath', '', '-cp', classpath, '-d', str(classes),
         *sorted(source_files)], check=True)
    result = subprocess.check_output(
        [str(args.jdk / 'bin/java'), '-Xmx32m', '-XX:ActiveProcessorCount=2',
         '-cp', classpath + os.pathsep + str(classes),
         'it.unimib.datai.nanofaas.controlplane.config.OriginalMetricsProbe'])
    (output / 'results.tsv').write_bytes(result)
    if args.record:
        (here / 'results.tsv').write_bytes(result)
        print(f"RECORDED {len(result.splitlines())} observation rows from {output}")
        return
    assert result == expected, 'exporter observations differ from recorded results'
    print(f"PASS: reproduced {len(expected.splitlines())} observation rows byte-for-byte "
          f"in {output}; {len(manifest['unchangedProductionSources'])} original sources, "
          f"{len(manifest['standIns'])} declared stand-ins, {len(jars)} hash-checked JARs")


if __name__ == '__main__':
    main()
