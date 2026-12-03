#!/usr/bin/env python3
"""Replay original SyncQueueMetrics with hash-checked, already cached dependencies."""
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
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    here = Path(__file__).resolve().parent
    manifest = json.loads((here / 'provenance.json').read_text())
    driver = here / 'SyncMetricsExportProbe.java'
    expected = (here / 'results.tsv').read_bytes()
    assert digest(driver.read_bytes()) == manifest['driverSha256']
    assert digest(expected) == manifest['resultsSha256']
    jars = []
    for dependency in manifest['dependencies']:
        jar = (args.dependency_cache / dependency['file']).resolve(strict=True)
        assert digest(jar.read_bytes()) == dependency['sha256'], jar
        jars.append(str(jar))
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    classes = output / 'classes'
    classes.mkdir()
    sources = []
    for source in manifest['unchangedProductionSources']:
        raw = subprocess.check_output(['git', '-C', str(args.java_repo), 'show',
                                       manifest['baseline'] + ':' + source['source']])
        assert digest(raw) == source['sha256'], source['source']
        target = output / Path(source['source']).name
        target.write_bytes(raw)
        sources.append(str(target))
    classpath = ':'.join(jars)
    subprocess.run([str(args.jdk / 'bin/javac'), '-J-Xmx128m', '-J-XX:ActiveProcessorCount=2',
                    '-sourcepath', '', '-cp', classpath, '-d', str(classes),
                    *sources, str(driver)], check=True)
    result = subprocess.check_output([str(args.jdk / 'bin/java'), '-Xmx32m',
                                      '-XX:ActiveProcessorCount=2', '-cp',
                                      classpath + ':' + str(classes), 'SyncMetricsExportProbe'])
    (output / 'results.tsv').write_bytes(result)
    assert result == expected, 'Exporter observations differ from recorded results'
    print(f"Reproduced {manifest['scrapes']} scrapes byte-for-byte in {output}")


if __name__ == '__main__':
    main()
