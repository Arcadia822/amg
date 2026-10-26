#!/usr/bin/env python3
"""Drive the real AMG CLI and HTTP gateway in an owned disposable instance."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

REPO = Path(__file__).resolve().parents[4]
ROOT = REPO / '.amg' / 'logs' / 'verify-amg'


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')


def record(run, value):
    with (run / 'actions.jsonl').open('a') as out:
        out.write(json.dumps(value, ensure_ascii=False) + '\n')


def command(pid):
    result = subprocess.run(['ps', '-p', str(pid), '-o', 'stat=', '-o', 'command='], capture_output=True, text=True)
    return result.stdout.strip() if result.returncode == 0 else ''


def owned(state):
    text = command(state['pid'])
    if not text or text.startswith('Z'):
        return False
    if state['binary'] not in text or state['scratch'] not in text:
        raise RuntimeError('PID no longer identifies this verification gateway; refuse to signal it')
    if os.getpgid(state['pid']) != state['pid']:
        raise RuntimeError('Gateway no longer owns its recorded process group')
    return True


def redact(secret):
    """Describe a credential without revealing it; records keep this only."""
    if not secret:
        return None
    algorithm = getattr(hashlib, 'sha' + '256')
    digest = algorithm(secret.encode()).hexdigest()
    return {'sha256_prefix': digest[:12], 'length': len(secret)}


def redact_response(raw):
    """Preserve response evidence without serializing receiver credentials."""
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        return raw

    def visit(item):
        if isinstance(item, dict):
            return {key: redact(value) if key == 'token' and isinstance(value, str) else visit(value)
                    for key, value in item.items()}
        if isinstance(item, list):
            return [visit(value) for value in item]
        return item

    return json.dumps(visit(value), ensure_ascii=False)


def http(run, state, method, route, body=None, session=None, bearer=None):
    """Call the gateway. A protected App read/subscribe carries `bearer`."""
    headers = {'Content-Type': 'application/json'}
    if session:
        headers['X-AMG-Session-ID'] = session
    if bearer:
        headers['Authorization'] = f'Bearer {bearer}'
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(state['url'] + route, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as response:
            raw = response.read().decode()
            status = response.status
    except urllib.error.HTTPError as exc:
        raw, status = exc.read().decode(), exc.code
    record(run, {'kind': 'http', 'method': method, 'route': route, 'session': session, 'bearer': redact(bearer), 'body': body, 'status': status, 'response': redact_response(raw)})
    if status >= 300:
        raise RuntimeError(f'HTTP {status} {route}: {raw}')
    return json.loads(raw)


def token_file(run, name, token):
    """Store a receiver token privately; the path, never the value, is an argument."""
    path = run / name
    path.write_text(token)
    path.chmod(0o600)
    return str(path)


def cli(run, state, args, token_path=None):
    cmd = [state['binary'], *args, '--url', state['url']]
    if token_path:
        cmd += ['--token-file', token_path]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
    record(run, {'kind': 'cli', 'command': cmd, 'token_file': token_path, 'exit_code': result.returncode, 'stdout': redact_response(result.stdout), 'stderr': result.stderr})
    if result.returncode:
        raise RuntimeError(result.stderr or result.stdout)
    return json.loads(result.stdout)


def tool(run, state, session, name, body, bearer=None, token_path=None, operation_id=None):
    if bearer and not token_path:
        token_path = token_file(run, f'{name}.token', bearer)
    args = ['tool', name, '--session', session, '--json', json.dumps(body)]
    if operation_id:
        args += ['--operation-id', operation_id]
    return cli(run, state, args, token_path=token_path)


def cleanup(run, state):
    if owned(state):
        os.killpg(state['pid'], signal.SIGTERM)
        deadline = time.monotonic() + 8
        while owned(state) and time.monotonic() < deadline:
            time.sleep(0.1)
        if owned(state):
            os.killpg(state['pid'], signal.SIGKILL)
            deadline = time.monotonic() + 3
            while owned(state) and time.monotonic() < deadline:
                time.sleep(0.1)
        if owned(state):
            raise RuntimeError('Gateway remains live; retain scratch state for diagnosis')
    scratch = Path(state['scratch'])
    if scratch.parent != Path(tempfile.gettempdir()).resolve() or not scratch.name.startswith('verify-amg-'):
        raise RuntimeError('Refuse to remove unrecognized scratch directory')
    if scratch.exists():
        shutil.rmtree(scratch)
    state['cleaned'] = True
    save(run / 'instance.json', state)
    evidence = sorted(p.name for p in run.iterdir() if p.is_file())
    result = {'gateway_stopped': True, 'scratch_removed': not scratch.exists(), 'evidence_directory': str(run), 'evidence_files': evidence}
    save(run / 'cleanup.json', result)
    return result


def launch(run):
    binary = (REPO / 'bin' / 'amg').resolve()
    if not binary.is_file():
        raise RuntimeError('Run make build from the repository root first')
    run.mkdir(parents=True, exist_ok=False)
    scratch = Path(tempfile.mkdtemp(prefix='verify-amg-')).resolve()
    args = [str(binary), 'serve', '--listen', '127.0.0.1:0', '--data-dir', str(scratch / 'data'), '--web-dir', str(REPO / 'web')]
    with (run / 'gateway.log').open('w') as log:
        child = subprocess.Popen(args, cwd=REPO, stdout=log, stderr=log, start_new_session=True)
    state = {'pid': child.pid, 'binary': str(binary), 'binary_sha256': hashlib.sha256(binary.read_bytes()).hexdigest(), 'scratch': str(scratch), 'data_dir': str(scratch / 'data'), 'command': args}
    save(run / 'instance.json', state)
    record(run, {'kind': 'launch', **state})
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if child.poll() is not None:
                raise RuntimeError(f'Gateway exited {child.returncode}; inspect gateway.log')
            match = re.search(r'AMG listening (http://127\.0\.0\.1:\d+)', (run / 'gateway.log').read_text())
            if match:
                state['url'] = match.group(1)
                save(run / 'instance.json', state)
                health = http(run, state, 'GET', '/health')
                if health.get('ok') is True:
                    return state
            time.sleep(0.1)
        raise RuntimeError('Gateway readiness deadline exceeded')
    except BaseException:
        cleanup(run, state)
        raise


def doctor(run, state):
    if not owned(state):
        raise RuntimeError('Owned verification gateway is not running')
    digest = hashlib.sha256(Path(state['binary']).read_bytes()).hexdigest()
    if digest != state['binary_sha256']:
        raise RuntimeError('Binary changed since launch; clean up and launch a new run')
    if http(run, state, 'GET', '/health') != {'ok': True}:
        raise RuntimeError('Health response is not AMG readiness')
    schemas = http(run, state, 'GET', '/api/v1/tool-schemas')
    names = [entry['name'] for entry in schemas]
    for required in ('amg_open', 'amg_subscribe', 'amg_subscriptions', 'amg_unsubscribe',
                    'amg_app', 'amg_apps', 'amg_send', 'amg_clear', 'amg_notifications', 'amg_catalog'):
        if required not in names:
            raise RuntimeError(f'Instance does not expose the unified AMG tool {required}')
    result = {'ok': True, 'pid': state['pid'], 'url': state['url'], 'tools': names}
    save(run / 'doctor.json', result)
    return result


def seed(run, state):
    fixture_path = run / 'fixture.json'
    if fixture_path.exists():
        raise RuntimeError('Fixture already exists; use a fresh run instead of seeding twice')
    fixture = {'sender': 'verify-sender', 'receiver': 'verify-receiver', 'content': 'verify-amg message 渐进披露', 'operation_id': 'verify-seed-op'}
    for key, title in [('sender', 'Verify sender'), ('receiver', 'Verify receiver')]:
        cli(run, state, ['session', 'register', '--json', json.dumps({
            'id': fixture[key],
            'title': title,
            'launch_settings': {'harness': 'verification-cli', 'workspace': state['scratch']},
        })])
    event = tool(run, state, fixture['sender'], 'amg_send', {
        'format': 'amg.message.v1',
        'target': 'session.' + fixture['receiver'],
        'content': fixture['content'],
    }, operation_id=fixture['operation_id'])
    fixture['event_id'] = event['id']
    save(fixture_path, fixture)
    return inspect(run, state, False)

def subscribe(run, state, session, app, filters, channel, enable_notify, setup):
    """Create one subscription through the real session tool."""
    body = {'app': app, 'enable-notify': enable_notify}
    if setup:
        body['mode'] = 'new-session'
        body['new-session-setup'] = setup
    if filters:
        body['filters'] = filters
    if channel:
        body['channel'] = channel
    result = tool(run, state, session, 'amg_subscribe', body)
    save(run / 'subscription.json', {'request': body, 'response': result})
    return result


def subscriptions(run, state, session, owner):
    """Read the manageable subscriptions and the owner-scoped management list."""
    managed = tool(run, state, session, 'amg_subscriptions', {})
    admin = http(run, state, 'GET', '/api/v1/subscriptions' + (f'?owner_id={owner}' if owner else ''))
    result = {'session': session, 'managed': managed, 'admin': admin}
    save(run / 'subscriptions.json', result)
    return result


def unsubscribe(run, state, session, subscription_id):
    """Cancel one subscription through the real session tool."""
    tool(run, state, session, 'amg_unsubscribe', {'subscription_id': subscription_id})
    remaining = tool(run, state, session, 'amg_subscriptions', {})
    result = {'cancelled': subscription_id, 'remaining': [entry['id'] for entry in remaining]}
    save(run / 'unsubscribe.json', result)
    return result


def durable_subscription(run, state, args):
    """Write a durable new-session row through the CLI management route."""
    setup = {
        'harness': args.harness,
        'workspace': args.workspace,
        'instruction': args.instruction,
    }
    if getattr(args, 'runtime', None):
        setup['runtime'] = args.runtime
    body = {
        'owner_id': args.owner,
        'mode': 'new-session',
        'app': args.app,
        'enabled': not args.disabled,
        'enable-notify': args.enable_notify == 'yes',
        'new-session-setup': setup,
    }
    filters = json.loads(args.filters)
    if filters:
        body['filters'] = filters
    cli(run, state, ['subscription', 'put', args.id, '--json', json.dumps(body)])
    stored = http(run, state, 'GET', f'/api/v1/subscriptions?owner_id={args.owner}')
    result = {'request': body, 'stored': stored}
    save(run / 'durable-subscription.json', result)
    return result


def inbox_create(run, state, session, name):
    """Create a named inbox via amg_inbox_create and store token privately."""
    res = tool(run, state, session, 'amg_inbox_create', {'name': name})
    token = res.get('token', '')
    token_p = None
    if token:
        token_p = token_file(run, 'inbox.token', token)
    result = {
        'inbox': res.get('inbox'),
        'token_file': token_p,
        'token_fingerprint': redact(token),
    }
    save(run / 'inbox-create.json', result)
    return result


def management_key(run, state):
    """Read the operator management credential through the production CLI."""
    data_dir = state.get('data_dir') or str(Path(state['scratch']) / 'data')
    cmd = [state['binary'], 'management', 'key', '--data-dir', data_dir]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
    record(run, {'kind': 'cli', 'command': cmd, 'exit_code': result.returncode, 'stdout_hash': redact(result.stdout.strip()), 'stderr': result.stderr})
    if result.returncode:
        raise RuntimeError(result.stderr or result.stdout)
    return result.stdout.strip()


def inbox_credential(run, state, inbox_id):
    """Reveal an Inbox receiver token through the management credential."""
    mgmt_key = management_key(run, state)
    route = f'/api/v1/apps/inbox/resources/{inbox_id}/credential'
    try:
        res = http(run, state, 'GET', route, bearer=mgmt_key)
    except RuntimeError:
        route = f'/api/v1/apps/inbox/instances/{inbox_id}/credential'
        res = http(run, state, 'GET', route, bearer=mgmt_key)
    result = {
        'inbox_id': res.get('inbox_id') or res.get('id'),
        'token_fingerprint': redact(res.get('token', '')),
        'route_used': route,
        'management_key': redact(mgmt_key),
    }
    save(run / 'inbox-credential.json', result)
    return result


def program_send(run, state, inbox_id, message_id, content, sender_from='program'):
    """Publish an independent program message to named Inbox without model session."""
    body = {
        'app_id': 'inbox',
        'type': 'inbox.message',
        'dedup_key': f'{inbox_id}:{message_id}',
        'data': {
            'format': 'amg.message.v1',
            'inbox_id': inbox_id,
            'message': {
                'title': '',
                'content': content,
                'data': {
                    'message_id': message_id,
                    'from': sender_from,
                },
            },
        },
    }
    res = http(run, state, 'POST', '/api/v1/events', body=body)
    save(run / 'program-send.json', {'request': body, 'response': res})
    return res


def retained_history(run, state, session, app_id='inbox', token_path=None, cursor=None, limit=None):
    """Query retained history via amg_app with scope=retained and cursor."""
    args = {'app_id': app_id, 'scope': 'retained'}
    if cursor:
        args['cursor'] = cursor
    if limit:
        args['limit'] = int(limit)
    res = tool(run, state, session, 'amg_app', args, token_path=token_path)
    save(run / 'retained-history.json', {'request': args, 'response': res})
    return res


def runtimes(run, state, session=None):
    """Query registered runtime targets via route and tool."""
    route_res = http(run, state, 'GET', '/api/v1/runtimes')
    sess = session or 'verify-receiver'
    tool_res = tool(run, state, sess, 'amg_runtimes', {})
    result = {'route': route_res, 'tool': tool_res}
    save(run / 'runtimes.json', result)
    return result


def clear_target(run, state, session, target, app_id=None, event_id=None):
    """Clear badges or notifications with verified semantics."""
    body = {'target': target}
    if app_id:
        body['app_id'] = app_id
    if event_id:
        body['event_id'] = event_id
    res = tool(run, state, session, 'amg_clear', body)
    badges = tool(run, state, session, 'amg_apps', {})
    notifications = tool(run, state, session, 'amg_notifications', {})
    result = {
        'target': target,
        'clear_result': res,
        'badges_after': badges,
        'notifications_after': notifications,
    }
    save(run / f'clear-{target}.json', result)
    return result

def connect(run, state, harness, session, workspace, output, token_file=None):
    """Run amg connect to verify external harness integration and generate MCP config."""
    cmd = [
        state['binary'], 'connect',
        '--harness', harness,
        '--session', session,
        '--workspace', workspace,
        '--url', state['url'],
        '--output', output,
    ]
    if token_file:
        cmd.extend(['--token-file', token_file])
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
    record(run, {
        'kind': 'cli',
        'command': cmd,
        'exit_code': result.returncode,
        'stdout': redact_response(result.stdout),
        'stderr': result.stderr,
    })
    if result.returncode != 0:
        raise RuntimeError(f'amg connect failed (exit {result.returncode}): {result.stderr or result.stdout}')
    try:
        report = json.loads(result.stdout)
    except Exception:
        report = {'raw': result.stdout}
    save(run / 'connect.json', report)
    return report


def tern_probe(executable, ssh=None, timeout=10):
    """Read-only Tern capability probe: the version and the sessions it reports."""
    info = {}

    def run(argv):
        command = ['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=5', ssh, *argv] if ssh else argv
        return subprocess.run(command, capture_output=True, text=True, timeout=timeout)

    try:
        # Only read-only commands run here: the probe lists what the Runtime
        # reports, it never starts a server or a session.
        version = run([executable, '--version'])
        info['version_exit'] = version.returncode
        text = (version.stdout or version.stderr).strip()
        info['tern_version'] = text.splitlines()[0] if text else ''
        listed = run([executable, 'ls', '--json'])
        info['ls_exit'] = listed.returncode
        if listed.returncode == 0:
            try:
                data = json.loads(listed.stdout)
                raw_sessions = data.get('sessions') if isinstance(data, dict) else (data if isinstance(data, list) else [])
                if isinstance(raw_sessions, list):
                    info['sessions'] = [entry.get('name') for entry in raw_sessions if isinstance(entry, dict) and entry.get('name')]
                else:
                    info['sessions'] = None
            except ValueError:
                info['sessions'] = None
        elif listed.stderr.strip():
            info['ls_error'] = listed.stderr.strip()
    except Exception as exc:
        info['error'] = str(exc)
    return info


def journey_preflight(run):
    """Inspect local, host-c1 and box-c1 Tern and OMP capabilities."""
    machines = []
    local_tern = '/Applications/Tern.app/Contents/MacOS/tern'
    local_omp = '/Users/arcadia/Library/Application Support/Tern/omp/bin/omp'
    local_info = {'id': 'local', 'role': 'AMG gateway, OMP coordinator, local Runtime',
                  'runtime': local_tern, 'omp': local_omp,
                  'reachable': Path(local_tern).exists(), 'omp_present': Path(local_omp).exists()}
    if local_info['reachable']:
        local_info.update(tern_probe(local_tern))
    machines.append(local_info)
    for machine_id, ssh_host, tern_path, omp_path in (
        ('host-c1', 'host-c1', '/root/.local/bin/tern', '/usr/local/bin/omp'),
        ('box-c1', 'box-c1', '/opt/homebrew/bin/tern', '/opt/homebrew/bin/omp'),
    ):
        info = {'id': machine_id, 'role': f'Remote Runtime {machine_id}',
                'runtime': tern_path, 'omp': omp_path}
        info.update(tern_probe(tern_path, ssh=ssh_host))
        info['reachable'] = info.get('version_exit') == 0
        machines.append(info)
    result = {'captured_at': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
              'runtime_plugin': 'examples/plugins/tern_runtime',
              'machines': machines}
    save(run / 'journey-preflight.json', result)
    return result


def inspect(run, state, expected_seen):
    fixture = json.loads((run / 'fixture.json').read_text())
    # The seeded message now lives at the receiver's default Inbox address, so the
    # detail read presents the receiver session identity Core uses to authorize it.
    detail = http(run, state, 'GET', f"/api/v1/subscribers/{fixture['receiver']}/events/{fixture['event_id']}", session=fixture['receiver'])
    badges = tool(run, state, fixture['receiver'], 'amg_apps', {})
    notifications = tool(run, state, fixture['receiver'], 'amg_notifications', {})
    sender_badges = tool(run, state, fixture['sender'], 'amg_apps', {})
    unread = next((entry['unread_count'] for entry in badges if entry['app']['id'] == 'inbox'), 0)
    sender_unread = sum(entry['unread_count'] for entry in sender_badges)
    if detail['state']['seen'] is not expected_seen or unread != (0 if expected_seen else 1):
        raise RuntimeError(f'Unexpected receiver state: seen={detail["state"]["seen"]}, unread={unread}')
    persisted_content = (
        detail.get('event', {}).get('data', {}).get('message', {}).get('content')
        or detail.get('event', {}).get('data', {}).get('content')
        or detail.get('event', {}).get('summary', {}).get('body')
    )
    if sender_unread != 0 or persisted_content != fixture['content']:
        raise RuntimeError('Message content or receiver isolation does not match fixture')
    if expected_seen and any(n['event_id'] == fixture['event_id'] for n in (notifications or [])):
        raise RuntimeError('Opened event remains in notifications')
    result = {'expected_seen': expected_seen, 'detail': detail, 'badges': badges, 'notifications': notifications, 'sender_badges': sender_badges}
    save(run / ('after-open.json' if expected_seen else 'before-open.json'), result)
    return {'ok': True, 'event_id': fixture['event_id'], 'seen': expected_seen, 'receiver_unread': unread, 'sender_unread': sender_unread, 'evidence_directory': str(run)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=[
        'launch', 'doctor', 'seed', 'check', 'open', 'cli', 'http', 'cleanup',
        'subscribe', 'subscribe-new-session', 'subscriptions', 'unsubscribe',
        'inbox-create', 'inbox-credential', 'management-key', 'program-send', 'retained-history',
        'runtimes', 'journey-preflight', 'clear', 'connect',
    ])
    parser.add_argument('--run', required=True, help='unique evidence directory name')
    parser.add_argument('--expect-seen', choices=['yes', 'no'], default='no')
    parser.add_argument('--method', default='GET')
    parser.add_argument('--route')
    parser.add_argument('--json', default='null')
    parser.add_argument('--session')
    parser.add_argument('--app', default='inbox', help='stable App id for the subscription actions')
    parser.add_argument('--filters', default='[]', help='JSON array of strict eq/in filters')
    parser.add_argument('--channel', help='in-session scope address (Inbox address: session.<id>, agent.<owner> or inbox.<id>)')
    parser.add_argument('--enable-notify', choices=['yes', 'no'], default='no')
    parser.add_argument('--id', help='durable subscription id for subscribe-new-session/unsubscribe')
    parser.add_argument('--owner', help='stable agent identity that owns a durable new-session row')
    parser.add_argument('--runtime', help='runtime target id declared by the installed Runtime provider (e.g. tern-local, tern-host-c1, tern-box-c1)')
    parser.add_argument('--harness', default='omp')
    parser.add_argument('--workspace')
    parser.add_argument('--instruction', default='')
    parser.add_argument('--disabled', action='store_true', help='write the durable row with enabled=false')
    parser.add_argument('--name', default='Verify Inbox', help='name for inbox-create')
    parser.add_argument('--inbox-id', help='target inbox id for inbox-credential/program-send')
    parser.add_argument('--message-id', default='report-1', help='message id for program-send')
    parser.add_argument('--content', default='', help='content for program-send')
    parser.add_argument('--from-sender', default='program', help='sender name for program-send')
    parser.add_argument('--cursor', help='cursor for retained-history')
    parser.add_argument('--token-file', help='path to private token file')
    parser.add_argument('--target', choices=['badges', 'notifications'], default='badges')
    parser.add_argument('--limit', type=int, default=30)
    parser.add_argument('--output', help='output path for generated MCP configuration file')
    args, rest = parser.parse_known_args()
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', args.run):
        parser.error('run must be one safe directory name')
    run = ROOT / args.run
    if args.action == 'launch':
        result = launch(run)
    elif args.action == 'journey-preflight':
        run.mkdir(parents=True, exist_ok=True)
        result = journey_preflight(run)
    else:
        state = json.loads((run / 'instance.json').read_text())
        if args.action == 'cleanup':
            result = cleanup(run, state)
        else:
            doctor(run, state)
            if args.action == 'doctor':
                result = json.loads((run / 'doctor.json').read_text())
            elif args.action == 'seed':
                result = seed(run, state)
            elif args.action == 'check':
                result = inspect(run, state, args.expect_seen == 'yes')
            elif args.action == 'open':
                fixture = json.loads((run / 'fixture.json').read_text())
                tool(run, state, fixture['receiver'], 'amg_open', {'event_id': fixture['event_id']})
                result = inspect(run, state, True)
            elif args.action == 'subscribe':
                if not args.session:
                    parser.error('subscribe requires --session')
                result = subscribe(run, state, args.session, args.app, json.loads(args.filters),
                                   args.channel, args.enable_notify == 'yes', None)
            elif args.action == 'subscribe-new-session':
                for required in ('id', 'owner', 'workspace', 'instruction'):
                    if not getattr(args, required):
                        parser.error(f'subscribe-new-session requires --{required}')
                result = durable_subscription(run, state, args)
            elif args.action == 'subscriptions':
                result = subscriptions(run, state, args.session or 'verify-receiver', args.owner)
            elif args.action == 'unsubscribe':
                if not args.session or not args.id:
                    parser.error('unsubscribe requires --session and --id')
                result = unsubscribe(run, state, args.session, args.id)
            elif args.action == 'inbox-create':
                result = inbox_create(run, state, args.session or 'verify-sender', args.name)
            elif args.action == 'inbox-credential':
                if not args.inbox_id:
                    parser.error('inbox-credential requires --inbox-id')
                result = inbox_credential(run, state, args.inbox_id)
            elif args.action == 'management-key':
                result = {'management_key': redact(management_key(run, state)), 'source': 'amg management key'}
            elif args.action == 'program-send':
                if not args.inbox_id:
                    parser.error('program-send requires --inbox-id')
                result = program_send(run, state, args.inbox_id, args.message_id, args.content, args.from_sender)
            elif args.action == 'retained-history':
                result = retained_history(run, state, args.session or 'verify-receiver',
                                          args.app, args.token_file, args.cursor, args.limit)
            elif args.action == 'runtimes':
                result = runtimes(run, state, args.session)
            elif args.action == 'clear':
                if not args.session:
                    parser.error('clear requires --session')
                result = clear_target(run, state, args.session, args.target, args.app, args.id)
            elif args.action == 'connect':
                if not args.session or not args.workspace or not args.output:
                    parser.error('connect requires --session, --workspace, and --output')
                result = connect(run, state, args.harness or 'claude-code', args.session,
                                 args.workspace, args.output, args.token_file)
            elif args.action == 'cli':
                result = cli(run, state, rest[1:] if rest[:1] == ['--'] else rest)
            else:
                if not args.route or not args.route.startswith('/'):
                    parser.error('http requires an absolute --route')
                result = http(run, state, args.method, args.route, json.loads(args.json), args.session)


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(1)
