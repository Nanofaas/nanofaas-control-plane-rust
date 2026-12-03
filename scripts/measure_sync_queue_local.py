import contextlib
import hashlib
import json
from pathlib import Path
import sys
import tempfile
sys.path.insert(0, str(Path('scripts').resolve()))
import check_async_queue_local as probe

binary = Path(sys.argv[1]).resolve()
original_server = probe.server
settings = ('--nanofaas.admission.profile=SYNC_QUEUE',
            '--nanofaas.invocation.async-enabled=true',
            '--sync-queue.admission-enabled=false',
            '--sync-queue.max-queue-wait=10s')
@contextlib.contextmanager
def sync_server(*args, **kwargs):
    with original_server(*args, **kwargs, extra_args=settings) as running:
        yield running
probe.server = sync_server
with tempfile.TemporaryDirectory(prefix='nanofaas-sync-release-') as root:
    result = probe.check_queue(binary, Path(root))
result.update(binarySha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
              executableBytes=binary.stat().st_size, startupArguments=settings,
              scope='Existing 16-execution queue probe through SYNC_QUEUE with explicit async capability; three RSS checkpoints, not sampled peak, soak or complete edge footprint.')
print(json.dumps(result, indent=2))
