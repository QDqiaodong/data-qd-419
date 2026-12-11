from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from http.server import ThreadingHTTPServer
from pathlib import Path
import sys
import tempfile
from threading import Barrier, Thread
import time
from urllib.error import HTTPError, URLError
from partition import Node, Router
from service import Handler, proxy, request


def ready(address):
    deadline = time.monotonic() + 7
    while True:
        try:
            request(address, '/health')
            return
        except (URLError, TimeoutError):
            if time.monotonic() >= deadline:
                raise
            time.sleep(.05)


def scenario(router, left, right):
    for address in (router, left, right):
        ready(address)

    def put(key):
        assert request(router, f'/event/{key}', {'text': f'capture-{key}'}) == {'text': f'capture-{key}'}

    for key in range(12):
        put(key)
    assert request(router, '/event/3')['layout'] == 2
    assert request(router, '/begin', {}) == {'phase': 'copy'}
    put(12)
    assert request(left, '/rows/2/0/12') == request(left, '/rows/4/0/12') == {'text': 'capture-12'}
    gate = Barrier(5, timeout=5)

    def producer(index):
        gate.wait()
        for key in range(13 + index * 6, 19 + index * 6):
            put(key)

    with ThreadPoolExecutor(max_workers=4) as workers:
        jobs = [workers.submit(producer, index) for index in range(4)]
        gate.wait()
        assert request(router, '/migrate', {})['phase'] == 'new'
        for job in jobs:
            job.result(timeout=12)
    put(37)
    for key in range(38):
        got = request(router, f'/event/{key}')
        assert got == {'text': f'capture-{key}', 'layout': 4, 'bucket': key % 4}
        assert request((left, right)[key % 4 // 2], f'/rows/4/{key % 4}/{key}') == {'text': f'capture-{key}'}
    try:
        request(router, '/event/3', {'text': 'different'})
    except HTTPError as error:
        with error:
            assert error.code == 409
    else:
        raise AssertionError('immutable event changed')
    print('2 to 4 buckets: both copies observed during migration; all 38 acknowledged events read from expected new nodes')


@contextmanager
def local(backend):
    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        server.backend = backend
        thread = Thread(target=server.serve_forever, kwargs={'poll_interval': .02})
        thread.start()
        try:
            yield f'127.0.0.1:{server.server_port}'
        finally:
            server.shutdown()
            thread.join()


def main(args=()):
    if len(args) == 3:
        scenario(*args)
    elif not args:
        with tempfile.TemporaryDirectory() as temp, ExitStack() as stack:
            root = Path(temp)
            nodes = tuple(stack.enter_context(local(Node(root / tag))) for tag in ('left', 'right'))
            gateway = stack.enter_context(local(Router(root / 'router', proxy(nodes))))
            scenario(gateway, *nodes)
    else:
        raise SystemExit('usage: demo.py [ROUTER LEFT RIGHT]')


if __name__ == '__main__':
    main(sys.argv[1:])
