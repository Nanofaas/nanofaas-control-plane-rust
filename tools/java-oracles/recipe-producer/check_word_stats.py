"""Invoke the actual Java Lite word-stats installation from the Rust core."""
from contextlib import ExitStack
from pathlib import Path
import sys

from sdk_process_check import callback_observer, child, request

server, java, install = sys.argv[1:]
api, management, function = 18080, 18081, 8080
env = {'PATH': '/bin:/usr/bin', 'LANG': 'C', 'JAVA_HOME': str(Path(java).parent.parent)}
base = f'http://127.0.0.1:{function}'
expected = {
    'wordCount': 3, 'uniqueWords': 2, 'averageWordLength': 4.0,
    'topWords': [{'word': 'mela', 'count': 2}, {'word': 'pera', 'count': 1}],
}
with ExitStack() as processes:
    processes.enter_context(child(
        [server, '--experimental-in-memory', '--listen', f'127.0.0.1:{api}',
         '--management-listen', f'127.0.0.1:{management}'],
        env, management, '/actuator/health',
    ))
    port, records, changed = processes.enter_context(callback_observer(api))
    processes.enter_context(child(
        [install], {**env, 'CALLBACK_URL': f'http://127.0.0.1:{port}/v1/internal/executions'},
        function, '/health',
    ))
    name = 'word-stats-lite'
    status, registered = request(api, 'POST', '/v1/functions', {
        'name': name, 'image': 'unused', 'executionMode': 'EXTERNAL',
        'maxRetries': 0, 'endpointUrl': f'{base}/invoke',
    })
    assert status == 201, (status, registered)
    status, result = request(api, 'POST', f'/v1/functions/{name}:invoke',
                             {'input': {'text': 'Mela pera mela', 'topN': 2}},
                             {'X-Trace-Id': 'gradle-word-stats'})
    assert status == 200 and result['status'] == 'success' and result['output'] == expected, (status, result)
    with changed:
        callback_path = f"/v1/internal/executions/{result['executionId']}:complete"
        assert changed.wait_for(lambda: any(r['path'] == callback_path for r in records), timeout=5)
        record = next(r for r in records if r['path'] == callback_path)
    assert record['status'] == 204 and record['attempt'] == '1' and record['trace'] == 'gradle-word-stats', record
    assert record['body']['output'] == expected, record
print('producer=gradle-installDist invocation=200 wordCount=3 callback=204 tracePreserved=true')
