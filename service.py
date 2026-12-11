"""HTTP transport for one archive router and two independent bucket nodes."""
import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from partition import Conflict, Node, Router


def request(address, path, payload=None):
    raw = None if payload is None else json.dumps(payload).encode()
    with urlopen(Request(f'http://{address}{path}', data=raw), timeout=8) as response:
        return json.load(response)


def proxy(addresses):
    def route(node, layout, bucket, key, text):
        return request(addresses[node], f'/rows/{layout}/{bucket}/{key}', None if text is None else {'text': text})
    return route


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.respond()

    def do_POST(self):
        self.respond()

    def respond(self):
        try:
            data, code = self.route(), 200
        except KeyError:
            data, code = {'error': 'unknown record or endpoint'}, 404
        except Conflict as error:
            data, code = {'error': str(error)}, 409
        except (ValueError, RecursionError) as error:
            data, code = {'error': str(error)}, 400
        except HTTPError as error:
            with error:
                data, code = json.load(error), error.code
        except (URLError, TimeoutError):
            data, code = {'error': 'bucket unavailable'}, 503
        raw = json.dumps(data).encode()
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def value(self):
        length = int(self.headers.get('Content-Length', '0'))
        if not 1 <= length <= 2048:
            raise ValueError('invalid body size')
        data = json.loads(self.rfile.read(length))
        if not isinstance(data, dict):
            raise ValueError('expected request object')
        return data.get('text')

    def route(self):
        backend = self.server.backend
        if self.path == '/health' and self.command == 'GET':
            return {'ready': True}
        if isinstance(backend, Router):
            if self.path == '/status' and self.command == 'GET':
                return backend.status()
            if self.path == '/begin' and self.command == 'POST':
                return backend.begin()
            if self.path == '/migrate' and self.command == 'POST':
                return backend.migrate()
            if self.path.startswith('/event/'):
                key = int(self.path.removeprefix('/event/'))
                return backend.get(key) if self.command == 'GET' else backend.put(key, self.value())
        elif self.path.startswith('/rows/'):
            keys = self.path.removeprefix('/rows/').split('/')
            if len(keys) == 3:
                coordinates = tuple(map(int, keys))
                return backend.get(*coordinates) if self.command == 'GET' else backend.put(*coordinates, self.value())
        raise KeyError(self.path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('role', choices=('node', 'router'))
    parser.add_argument('path')
    parser.add_argument('--nodes', nargs=2)
    parser.add_argument('--bind', default='127.0.0.1')
    args = parser.parse_args()
    if args.role == 'router' and not args.nodes:
        parser.error('router needs two node addresses')
    backend = Node(args.path) if args.role == 'node' else Router(args.path, proxy(args.nodes))
    with ThreadingHTTPServer((args.bind, 8080), Handler) as server:
        server.backend = backend
        server.serve_forever()


if __name__ == '__main__':
    main()
