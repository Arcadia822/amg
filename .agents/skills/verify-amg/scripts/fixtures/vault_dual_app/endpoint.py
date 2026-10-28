#!/usr/bin/env python3
"""Owned local HTTP endpoint for the vault dual-App fixture.

Records every request the fixture plugin's dispatch makes, so the operator observes
the real child's side effect at a real HTTP boundary instead of trusting the gateway's
report. Prints one readiness line on stdout and exits when `--once` requests have been
recorded (or on SIGTERM/SIGINT).

    python3 endpoint.py --out /abs/path/requests.jsonl --port 18080 --once 2
"""
import argparse
import json
import signal
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Recorder:
    def __init__(self, path, once):
        self.path = path
        self.once = once
        self.count = 0
        self.lock = threading.Lock()
        self.done = threading.Event()

    def append(self, record):
        with self.lock:
            with open(self.path, 'a', encoding='utf-8') as handle:
                handle.write(json.dumps(record, ensure_ascii=False) + '\n')
            self.count += 1
            if self.once and self.count >= self.once:
                self.done.set()


def build_handler(recorder):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def do_POST(self):
            length = int(self.headers.get('Content-Length') or 0)
            raw = self.rfile.read(length) if length else b''
            try:
                body = json.loads(raw.decode('utf-8')) if raw else None
            except ValueError:
                body = {'unparsed': raw.decode('utf-8', 'replace')}
            recorder.append({
                'path': self.path,
                'authorization': bool(self.headers.get('Authorization')),
                'body': body,
                'received_at': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
            })
            payload = b'{"ok":true}'
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self):
            payload = b'{"ok":true}'
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *args):
            pass

    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', required=True, help='JSONL file that receives every recorded request')
    parser.add_argument('--port', type=int, default=18080)
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--once', type=int, default=0, help='exit after N recorded requests (0 = until signalled)')
    parser.add_argument('--path', default='/vault-fixture', help='path the fixture dispatches to')
    args = parser.parse_args()

    open(args.out, 'a', encoding='utf-8').close()
    recorder = Recorder(args.out, args.once)
    server = ThreadingHTTPServer((args.host, args.port), build_handler(recorder))
    server.daemon_threads = True

    def stop(*_):
        recorder.done.set()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    threading.Thread(target=server.serve_forever, daemon=True).start()
    print('listening http://%s:%d%s' % (args.host, args.port, args.path), flush=True)
    recorder.done.wait()
    server.shutdown()
    server.server_close()
    print('recorded %d request(s) in %s' % (recorder.count, args.out), flush=True)


if __name__ == '__main__':
    sys.exit(main())
