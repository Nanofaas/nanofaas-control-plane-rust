"""Independent checks that an explicitly configured inventory cannot be skipped."""
import tempfile
from pathlib import Path
import unittest
import test_contract_inventory as fixtures


class ContractInventoryReview(unittest.TestCase):
    def test_explicit_null_scenarios_is_not_silently_disabled(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, head = fixtures._make_source_repo(root)
            manifest = fixtures._write_manifest(
                root, source_repo=source, head=head,
                sources=fixtures._source_hashes(source, [fixtures.SOURCE_JAVA, fixtures.SOURCE_TEST]),
                manifest_extra={'scenarios': None},
            )
            result = fixtures._run_checker(source, manifest)
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn('scenarios', result.stderr)


if __name__ == '__main__':
    unittest.main()
