#!/usr/bin/env python3
"""App storage probe fixture: one App tool that reads and commits a document.

The tool is the only external client of Core's App document store, so it can do what
no HTTP route exposes: read a document with its revision and commit it with an
expected revision. A commit against a stale revision returns the typed
`state_conflict` the store produces, which is what makes compare-and-set observable
from outside the gateway.

Wire shape (line-delimited JSON-RPC 2.0 on stdio):
- inbound requests: initialize, apps, app.tools, app.tool.call, runtimes, shutdown
- outbound reverse requests: ctx.state.read / ctx.state.commit with
  `{scope_id, app_id, input}`, where `input` is the raw JSON object.

Standard output is the protocol channel: nothing else may be written there.
"""
import json
import sys

APP_ID = 'appstateprobe'
TOOL = 'appstate_probe'
REVERSE_ID_BASE = 1_000_000

SCHEMA = {
    '$schema': 'https://json-schema.org/draft/2020-12/schema',
    'title': 'AppStateProbeEvent',
    'type': 'object',
    'properties': {
        'type': {'type': 'string', 'enum': ['probe.note']},
        'data': {'type': 'object', 'properties': {'text': {'type': 'string'}}},
    },
    'required': ['type'],
}

TOOL_SCHEMA = {
    'type': 'object',
    'properties': {
        'doc': {'type': 'string', 'description': 'Relative document name inside this App namespace.'},
        'action': {'type': 'string', 'enum': ['read', 'commit']},
        'expected': {'type': 'integer', 'minimum': 0, 'description': 'Revision the commit expects; 0 means the document must be absent.'},
        'payload': {'description': 'JSON value stored verbatim by a commit.'},
    },
    'required': ['doc', 'action'],
}


class Connection:
    def __init__(self):
        self.out = sys.stdout
        self.pending = {}
        self.next_reverse_id = REVERSE_ID_BASE

    def write(self, frame):
        self.out.write(json.dumps(frame, ensure_ascii=False) + '\n')
        self.out.flush()

    def respond(self, request_id, result=None, error=None):
        frame = {'jsonrpc': '2.0', 'id': request_id}
        if error is not None:
            frame['error'] = error
        else:
            frame['result'] = result if result is not None else {}
        self.write(frame)

    def call(self, method, params):
        """Send one reverse request and pump inbound frames until its answer arrives."""
        request_id = self.next_reverse_id
        self.next_reverse_id += 1
        self.write({'jsonrpc': '2.0', 'id': request_id, 'method': method, 'params': params})
        while request_id not in self.pending:
            line = sys.stdin.readline()
            if not line:
                raise RuntimeError('gateway closed the stream while waiting for %s' % method)
            line = line.strip()
            if line:
                self.handle(json.loads(line))
        return self.pending.pop(request_id)

    def handle(self, frame):
        if frame.get('method'):
            self.serve(frame)
            return
        if 'id' in frame:
            self.pending[frame['id']] = frame

    def serve(self, frame):
        request_id = frame.get('id')
        if request_id is None:
            return
        method = frame.get('method')
        params = frame.get('params') or {}
        if method == 'initialize':
            self.respond(request_id, {'protocol_version': 1, 'plugin_id': 'appstate_probe',
                                      'capabilities': {'cancel': True}})
        elif method == 'apps':
            self.respond(request_id, [{
                'id': APP_ID,
                'name': 'App storage probe',
                'delivery': {'modes': ['in-session'], 'default_mode': 'in-session', 'default_notify': False},
                'schema': SCHEMA,
            }])
        elif method == 'app.tools':
            self.respond(request_id, {'tools': [{
                'app': APP_ID,
                'name': TOOL,
                'description': 'Read or compare-and-set one App document; returns the revision or the typed conflict.',
                'input_schema': TOOL_SCHEMA,
            }]})
        elif method == 'app.tool.call':
            self.serve_tool(request_id, params)
        elif method == 'runtimes':
            self.respond(request_id, [])
        elif method == 'recognize':
            self.respond(request_id, {'recognized': False})
        elif method == 'shutdown':
            self.respond(request_id, {'ok': True})
            raise SystemExit(0)
        else:
            self.respond(request_id, error={'code': -32601, 'message': 'unknown method %r' % method})

    def serve_tool(self, request_id, params):
        if params.get('name') != TOOL:
            self.respond(request_id, error={'code': -32602, 'message': 'unknown tool %r' % params.get('name')})
            return
        payload = params.get('input') or {}
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except ValueError:
                payload = {}
        doc = payload.get('doc') or 'probe'
        action = payload.get('action') or 'read'
        scope = {'scope_id': params.get('scope_id'), 'app_id': params.get('app_id') or APP_ID}
        if action == 'read':
            # `input` is the JSON object the gateway decodes (reverseParams.Input is a
            # json.RawMessage), not a string containing one.
            answer = self.call('ctx.state.read', {**scope, 'input': {'doc': doc}})
            if 'error' in answer:
                error = answer['error'] or {}
                self.respond(request_id, {'ok': False, 'doc': doc, 'code': error.get('code'),
                                          'message': error.get('message'), 'data': error.get('data')})
                return
            result = answer.get('result') or {}
            self.respond(request_id, {'ok': True, 'doc': doc, 'revision': int(result.get('revision') or 0),
                                      'payload': result.get('payload')})
            return
        if action == 'commit':
            expected = int(payload.get('expected') or 0)
            body = {'doc': doc, 'expected': str(expected), 'payload': payload.get('payload')}
            answer = self.call('ctx.state.commit', {**scope, 'input': body})
            if 'error' in answer:
                error = answer['error'] or {}
                self.respond(request_id, {'ok': False, 'doc': doc, 'expected': expected,
                                          'code': error.get('code'), 'message': error.get('message'),
                                          'data': error.get('data')})
                return
            result = answer.get('result') or {}
            self.respond(request_id, {'ok': True, 'doc': doc, 'expected': expected,
                                      'revision': int(result.get('revision') or 0)})
            return
        self.respond(request_id, error={'code': -32602, 'message': 'unknown action %r' % action})




def main():
    conn = Connection()
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            frame = json.loads(line)
        except ValueError:
            continue
        conn.handle(frame)


if __name__ == '__main__':
    try:
        main()
    except (BrokenPipeError, SystemExit):
        pass
