#!/usr/bin/env python3
"""Vault dual-App fixture child: a real external plugin over stdio JSON-RPC 2.0.

The gateway starts this process with the environment its manifest declares, which is
where the vault injects `VAULT_FIXTURE_A_SECRET` and `VAULT_FIXTURE_B_SECRET`.
Answers a small subset of the plugin protocol:

- initialize / runtimes / shutdown: protocol boilerplate.
- apps: echoes the manifest declarations, so both Apps keep their credential and
  setting declarations exactly as the file states them.
- normalize: stamps each admitted event with the App that normalized it and a
  fingerprint of the value that App's declared environment variable actually holds.
  Only a fingerprint leaves the process; the value itself never does.
- dispatch: forwards one behavior event to that App's owned HTTP endpoint with the
  same fingerprint, so an observer outside the gateway can compare it.

Standard output is the protocol channel: nothing else may be written there.
"""
import hashlib
import json
import os
import sys
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
MANIFEST = os.path.join(HERE, 'plugin.json')
DISPATCH_TIMEOUT = 5.0


def load_manifest():
    with open(MANIFEST, 'r', encoding='utf-8') as handle:
        return json.load(handle)


def fingerprint(value):
    """Describe a value the same way the verification helper does."""
    if value is None:
        return None
    digest = hashlib.sha256(value.encode('utf-8')).hexdigest()
    return {'sha256_prefix': digest[:12], 'length': len(value)}


def app_env(manifest, app_id, kind):
    """Return the environment variable one App declares for one credential/setting."""
    for app in manifest.get('apps', []):
        if app.get('id') != app_id:
            continue
        for declaration in app.get(kind + 's', []) or []:
            return declaration.get('env')
    return None


def app_secret(manifest, app_id):
    env = app_env(manifest, app_id, 'credential')
    return os.environ.get(env) if env else None


def app_endpoint(manifest, app_id):
    env = app_env(manifest, app_id, 'setting')
    if env and os.environ.get(env):
        return os.environ[env]
    for app in manifest.get('apps', []):
        if app.get('id') != app_id:
            continue
        for setting in app.get('settings', []) or []:
            if setting.get('env') == env:
                return setting.get('default')
    return None


def normalize(manifest, params):
    event = params.get('event') or {}
    app_id = params.get('app_id') or ''
    if not app_env(manifest, app_id, 'credential'):
        return {'event': event}
    data = event.get('data') or {}
    data['fixture'] = {
        'normalized_by': app_id,
        'secret': fingerprint(app_secret(manifest, app_id)),
    }
    event['data'] = data
    return {'event': event}


def dispatch(manifest, params):
    event = params.get('event') or {}
    app_id = event.get('app_id') or ''
    endpoint = app_endpoint(manifest, app_id)
    if not endpoint:
        return False, 'no endpoint declared for app %r' % app_id
    body = {
        'plugin': manifest.get('id'),
        'app': app_id,
        'behavior_ids': params.get('behavior_ids') or [],
        'point': params.get('point'),
        'subscriber_id': params.get('subscriber_id'),
        'event_id': event.get('id'),
        'event_type': event.get('type'),
        'normalized_by': (event.get('data') or {}).get('fixture', {}).get('normalized_by'),
        'secret': fingerprint(app_secret(manifest, app_id)),
    }
    request = urllib.request.Request(
        endpoint,
        data=json.dumps(body).encode('utf-8'),
        headers={'Content-Type': 'application/json'},
        method='POST',
    )
    try:
        with urllib.request.urlopen(request, timeout=DISPATCH_TIMEOUT) as response:
            if response.status >= 300:
                return False, 'endpoint answered %s' % response.status
    except urllib.error.HTTPError as exc:
        return False, 'endpoint answered %s' % exc.code
    except Exception as exc:  # a dispatch that did not reach the endpoint is a failure
        return False, 'endpoint unreachable: %s' % exc
    return True, None


def respond(out, request_id, result=None, error=None):
    frame = {'jsonrpc': '2.0', 'id': request_id}
    if error is not None:
        frame['error'] = error
    else:
        frame['result'] = result if result is not None else {}
    out.write(json.dumps(frame, ensure_ascii=False) + '\n')
    out.flush()


def main():
    manifest = load_manifest()
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            request = json.loads(line)
        except ValueError:
            continue
        method = request.get('method')
        if not method:  # a response to a reverse request this fixture never sends
            continue
        request_id = request.get('id')
        if request_id is None:  # gateway control notification
            continue
        params = request.get('params') or {}
        if method == 'initialize':
            respond(out, request_id, {
                'protocol_version': 1,
                'plugin_id': manifest.get('id'),
                'capabilities': {'cancel': True},
            })
        elif method == 'apps':
            respond(out, request_id, manifest.get('apps') or [])
        elif method == 'runtimes':
            respond(out, request_id, [])
        elif method == 'recognize':
            respond(out, request_id, {'recognized': False})
        elif method == 'normalize':
            respond(out, request_id, normalize(manifest, params))
        elif method == 'dispatch':
            ok, detail = dispatch(manifest, params)
            if ok:
                respond(out, request_id, {})
            else:
                respond(out, request_id, error={'code': -32000, 'message': detail})
        elif method == 'shutdown':
            respond(out, request_id, {'ok': True})
            return
        else:
            respond(out, request_id, error={'code': -32601, 'message': 'unknown method %r' % method})


if __name__ == '__main__':
    try:
        main()
    except BrokenPipeError:
        pass
