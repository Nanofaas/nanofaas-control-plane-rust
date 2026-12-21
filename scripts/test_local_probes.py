"""Check the local Rust diagnostics without NanoLab or a server binary."""
import importlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch


class ProbeTest(unittest.TestCase):
    def test_diagnostics_import_without_benchmark_drivers(self):
        for name in ("check_retry_retention_local", "check_callback_metadata_local",
                     "check_slow_delivery_local"):
            with self.subTest(name=name):
                importlib.import_module(name)

    def test_queue_forwards_settings_without_replacing_the_server(self):
        import check_async_queue_local as probe

        with tempfile.TemporaryDirectory() as work, patch.object(
            probe, "upstream"
        ), patch.object(probe, "server", side_effect=RuntimeError("stop")) as server:
            probe.upstream.return_value.__enter__.return_value = (1, None, None, None)
            settings = ("--nanofaas.admission.profile=SYNC_QUEUE",)
            with self.assertRaisesRegex(RuntimeError, "stop"):
                probe.check_queue("binary", Path(work), extra_args=settings)
            server.assert_called_once_with("binary", Path(work), ttl="3s", extra_args=settings)

    def test_retention_reports_exclude_unrelated_and_missing_gauges(self):
        import check_async_queue_local as probe

        with patch.object(probe, "metrics", return_value={
            "execution_store_size": 0, "execution_waiters_retained": float("nan"),
            "other": 1,
        }):
            self.assertEqual(probe.retention_gauges(1), {
                "execution_store_size": 0, "execution_waiters_retained": None,
            })

    def test_metrics_profile_is_set_once(self):
        import check_async_queue_local as probe

        for args, expected in [((), "soak"), (("--metrics-profile", "basic"), "basic")]:
            with self.subTest(args=args), tempfile.TemporaryDirectory() as work, patch.object(
                probe.subprocess, "Popen", side_effect=RuntimeError("stop")
            ) as launch:
                with self.assertRaisesRegex(RuntimeError, "stop"):
                    with probe.server("binary", Path(work), extra_args=args):
                        self.fail("unexpected launch")
                command = launch.call_args.args[0]
                self.assertEqual(command.count("--metrics-profile"), 1)
                self.assertEqual(command[command.index("--metrics-profile") + 1], expected)
