"""Independent review regressions for trustworthy measurement and cleanup."""
import http.client
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts'))
import measure_local as measure


class MeasurementReview(unittest.TestCase):
    def test_bad_metrics_http_response_is_recorded_without_killing_sampler(self):
        recovered = threading.Event()
        calls = 0
        def gauges(_):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise http.client.IncompleteRead(b'', 1)
            recovered.set()
            return dict.fromkeys(measure.GAUGES, 0)
        with patch.object(measure, 'fetch_gauges', side_effect=gauges):
            sampler = measure.Sampler({}, 1, 'review', interval=.001)
            sampler.start()
            try:
                self.assertTrue(recovered.wait(1), 'sampler died on a failed metrics response')
            finally:
                sampler.stop()
            self.assertEqual(measure.summarize_sampler(sampler)['metricErrors'], 1)

    def test_cgroup_limits_use_process_membership(self):
        def read(path, *args, **kwargs):
            name = str(path)
            if name == '/proc/self/cgroup':
                return '0::/review-workload\n'
            if name == '/proc/meminfo':
                return 'MemTotal: 1048576 kB\n'
            if name == '/sys/fs/cgroup/review-workload/memory.max':
                return '1048576\n'
            if name.endswith('/memory.max'):
                return 'max\n'
            if name.endswith('/memory.current'):
                return '1000\n'
            if name.endswith('/cpu.max'):
                return 'max 100000\n'
            if name.endswith('/cpuset.cpus.effective'):
                return '0-3\n'
            raise OSError('fixture file unavailable')
        with patch.object(Path, 'read_text', new=read):
            self.assertEqual(measure.host_identity()['cgroup']['memoryMaxBytes'], 1048576)

    def test_unreadable_mapped_library_size_is_unknown_not_zero(self):
        maps = '1000-2000 r-xp 00000000 00:01 1 /missing-review-library.so\n'
        with patch.object(Path, 'read_text', return_value=maps):
            result = measure.shared_libraries(123, '/server')
        self.assertIsNone(result['totalUniqueBytes'])

    def test_sampler_can_join_without_shadowing_thread_internals(self):
        sampled = threading.Event()
        def gauges(_):
            sampled.set()
            return dict.fromkeys(measure.GAUGES, 0)
        with patch.object(measure, 'fetch_gauges', side_effect=gauges):
            sampler = measure.Sampler({}, 1, 'review', interval=.001)
            sampler.start()
            self.assertTrue(sampled.wait(1))
            sampler.stop()
            self.assertFalse(sampler.is_alive())

    def test_nonfinite_metric_values_are_malformed_not_json_numbers(self):
        for value in ('NaN', '+Inf', '-Inf'):
            with self.subTest(value=value):
                values = measure.parse_gauges(f'{measure.GAUGES[0]} {value}\n')
                self.assertIsNone(values[measure.GAUGES[0]])

    def test_missing_metric_series_counts_as_sampling_failure(self):
        sampler = measure.Sampler({}, 1, 'review')
        sampler.samples = [{'metrics': {}}, {'metrics': dict.fromkeys(measure.GAUGES, 0)}]
        self.assertEqual(measure.summarize_sampler(sampler)['metricErrors'], 1)

    def test_report_publication_failure_is_not_swallowed(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(Path, 'write_bytes', side_effect=OSError('disk full')):
                with self.assertRaises(OSError):
                    measure.write_outputs(Path(directory), {}, {}, {}, {}, None)


if __name__ == '__main__':
    unittest.main()
