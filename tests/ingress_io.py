#!/usr/bin/env python3
"""Ingress regressions with actual HTTP, WebSocket and SQLite I/O. No live calls.

Usage: python3 independent-io-probes.py /absolute/telecodex-binary
Every token, HOME, CODEX_HOME, workspace, SQLite DB and server is synthetic.
Reports behavior without encoding candidate-specific expected assertions.
"""
import base64
import contextlib
import hashlib
import html
import http.server
import json
import pathlib
import re
import signal
import socketserver
import sqlite3
import struct
import subprocess
import sys
import tempfile
import threading
import time

from ingress_transport import (NORMAL_SECONDS, READINESS_SECONDS, STALLED_SECONDS,
                               TEARDOWN_SECONDS, OwnedNativeServer, proxy_source, transport_probe)

BINARY = str(pathlib.Path(sys.argv[1]).resolve())


def inject_missing_binding(db_path, *, timeout=8, clock=time.monotonic,
                           wait=None):
    """Inject only after the first command and its exact session are durable.

    Release the write transaction between probes so native ingress can make
    progress. The successful readiness check and injection share one transaction.
    Clock/wait injection makes the asynchronous precondition deterministic in
    regressions; the real fixture waits on state, never on a guessed startup delay.
    """
    wait = wait or threading.Event().wait
    deadline = clock() + timeout
    attempts, sessions, ingress, last_error = 0, [], [], None
    while True:
        remaining = deadline - clock()
        if remaining <= 0:
            raise AssertionError(
                'missing_saved_binding readiness timeout: '
                f'chat=100 topic=7 owner=100 first_update=1 attempts={attempts} '
                f'sessions={sessions!r} ingress={ingress!r} sqlite={last_error!r}')
        attempts += 1
        db = None
        try:
            db = sqlite3.connect(pathlib.Path(db_path).resolve().as_uri() + '?mode=rw',
                                 uri=True, timeout=min(.1, remaining))
            db.execute('BEGIN IMMEDIATE')
            sessions = db.execute(
                'SELECT creator_user_id,busy FROM sessions '
                'WHERE chat_id=100 AND thread_id=7').fetchall()
            ingress = db.execute(
                'SELECT status,turn_id FROM incoming_updates WHERE update_id=1').fetchall()
            if sessions == [(100, 0)] and ingress == [('handled', None)]:
                changed = db.execute(
                    "UPDATE sessions SET codex_thread_id='missing-native-context',"
                    'force_fresh_thread=0 WHERE chat_id=100 AND thread_id=7 '
                    'AND creator_user_id=100 AND busy=0').rowcount
                assert changed == 1, ('missing_saved_binding injection rowcount', changed)
                db.commit()
                return changed
            db.rollback()
        except sqlite3.OperationalError as error:
            # Contention is transient; schema/SQL errors are fixture defects.
            if 'locked' not in str(error).lower():
                raise
            last_error = str(error)
        finally:
            if db is not None:
                db.close()
        remaining = deadline - clock()
        if remaining > 0:
            wait(min(.02, remaining))


def missing_binding_barrier_probe():
    """Real SQLite, deterministic delayed admission and never-arrives timeout."""
    with tempfile.TemporaryDirectory(prefix='telecodex-ingress-barrier-') as name:
        path = pathlib.Path(name) / 'state.sqlite'
        with sqlite3.connect(path) as db:
            db.executescript("""
                CREATE TABLE sessions(chat_id INTEGER,thread_id INTEGER,
                    creator_user_id INTEGER,busy INTEGER,codex_thread_id TEXT,
                    force_fresh_thread INTEGER,UNIQUE(chat_id,thread_id));
                CREATE TABLE incoming_updates(update_id INTEGER PRIMARY KEY,
                    status TEXT,turn_id INTEGER);
                INSERT INTO incoming_updates VALUES(1,'processing',NULL);
                INSERT INTO sessions VALUES(200,7,100,0,'other-chat',1);
                INSERT INTO sessions VALUES(100,8,100,0,'other-topic',1);
            """)
            # Reproduce the old poll2 failure before the asynchronous row exists.
            changed = db.execute(
                "UPDATE sessions SET codex_thread_id='missing-native-context',"
                'force_fresh_thread=0 WHERE chat_id=100 AND thread_id=7').rowcount
            assert changed == 0
        ticks, probes = [0.0], []
        def delayed_admission(interval):
            probes.append(interval)
            # This writer succeeds only if the probe released its transaction.
            with sqlite3.connect(path, timeout=0) as db:
                if len(probes) == 1:
                    db.execute("INSERT INTO sessions VALUES(100,7,100,0,'initial',1)")
                else:
                    assert db.execute('SELECT codex_thread_id,force_fresh_thread '
                                      'FROM sessions WHERE chat_id=100 AND thread_id=7').fetchone() == ('initial', 1)
                    db.execute("UPDATE incoming_updates SET status='handled' WHERE update_id=1")
            ticks[0] += interval
        assert inject_missing_binding(path, timeout=.2, clock=lambda: ticks[0],
                                      wait=delayed_admission) == 1
        assert len(probes) == 2, probes
        with sqlite3.connect(path) as db:
            assert db.execute('SELECT codex_thread_id,force_fresh_thread FROM sessions '
                              'WHERE chat_id=100 AND thread_id=7').fetchone() == ('missing-native-context', 0)
            assert db.execute('SELECT codex_thread_id FROM sessions '
                              'WHERE chat_id=200 OR thread_id=8 ORDER BY chat_id').fetchall() == [('other-topic',), ('other-chat',)]
            db.execute('DELETE FROM sessions WHERE chat_id=100 AND thread_id=7')
        ticks, probes = [0.0], []
        def never_arrives(interval):
            probes.append(interval)
            ticks[0] += interval
        try:
            inject_missing_binding(path, timeout=.05, clock=lambda: ticks[0],
                                   wait=never_arrives)
            raise AssertionError('missing target incorrectly passed the barrier')
        except AssertionError as error:
            assert 'readiness timeout' in str(error), error
            assert 'sessions=[]' in str(error) and "('handled', None)" in str(error), error
        assert len(probes) == 3 and ticks[0] == .05, (probes, ticks)
        with sqlite3.connect(path) as db:
            assert db.execute('SELECT count(*) FROM sessions WHERE chat_id=100 AND thread_id=7').fetchone() == (0,)
            assert db.execute("SELECT count(*) FROM sessions WHERE codex_thread_id='missing-native-context'").fetchone() == (0,)
    print(json.dumps({'scenario':'missing_binding_barrier',
                      'old_rowcount_zero_reproduced':True,
                      'delayed_session_and_ack_waited':True,
                      'never_arrives_failed_bounded':True,
                      'other_scopes_unchanged':True}), flush=True)


def wait_for_initial_turns(db_path, native_acks, *, timeout=READINESS_SECONDS,
                           clock=time.monotonic, wait=None, on_pending=None):
    """Observe exact durable starts AND native ACKs before injecting a steer."""
    deadline = clock() + timeout
    wait = wait or threading.Event().wait
    rows, acknowledged = [], set()
    while True:
        try:
            with contextlib.closing(sqlite3.connect(db_path, timeout=0)) as db:
                rows = db.execute(
                    'SELECT i.update_id,i.status,t.status,s.chat_id,s.thread_id,'
                    's.codex_thread_id,s.busy FROM incoming_updates i '
                    'JOIN turns t ON t.id=i.turn_id JOIN sessions s ON s.id=t.session_id '
                    'WHERE i.update_id BETWEEN 1 AND 5 ORDER BY i.update_id').fetchall()
        except sqlite3.OperationalError as error:
            if 'locked' not in str(error).lower(): raise
            rows = []  # Never admit from a previous snapshot after a failed read.
        acknowledged = native_acks()
        durable = len(rows) == 5 and all(
            row[:5] == (number, 'started', 'running', 99 + number, 6 + number)
            and row[6] == 1 for number, row in enumerate(rows, 1))
        threads = {row[5] for row in rows if row[5] is not None}
        if durable and len(threads) == 5 and threads == acknowledged:
            return rows
        if on_pending is not None:
            on_pending(rows, acknowledged)
        remaining = deadline - clock()
        if remaining <= 0:
            raise AssertionError('initial five native turns not ready: '
                                 f'rows={rows!r} acked={sorted(acknowledged)!r}')
        wait(min(.02, remaining))


def initial_turns_barrier_probe():
    """Deterministically delay the fifth ACK and reject a never-ready target."""
    with tempfile.TemporaryDirectory(prefix='telecodex-startup-barrier-') as name:
        path = pathlib.Path(name) / 'state.sqlite'
        with sqlite3.connect(path) as db:
            db.executescript('CREATE TABLE incoming_updates(update_id,status,turn_id);'
                             'CREATE TABLE turns(id,status,session_id);'
                             'CREATE TABLE sessions(id,chat_id,thread_id,codex_thread_id,busy);')
            for n in range(1, 6):
                db.execute('INSERT INTO incoming_updates VALUES(?,?,?)', (n,'started',n))
                db.execute('INSERT INTO turns VALUES(?,?,?)', (n,'running',n))
                db.execute('INSERT INTO sessions VALUES(?,?,?,?,?)', (n,99+n,6+n,f'thread-{n}',1))
            assert db.execute("SELECT count(*) FROM turns WHERE status='running'").fetchone() == (5,)
        acks = {f'thread-{n}' for n in range(1, 5)}
        ticks, probes = [0.0], []
        def delay_last_ack(interval):
            probes.append(interval)
            ticks[0] += interval
            acks.add('thread-5')
        assert len(wait_for_initial_turns(path, lambda: set(acks), timeout=.1,
                   clock=lambda: ticks[0], wait=delay_last_ack)) == 5
        assert len(probes) == 1, probes  # A DB-only barrier would incorrectly return immediately.
        acks.remove('thread-5')
        ticks, probes = [0.0], []
        def never_ready(interval):
            probes.append(interval)
            ticks[0] += interval
        try:
            wait_for_initial_turns(path, lambda: set(acks), timeout=.05,
                                   clock=lambda: ticks[0], wait=never_ready)
            raise AssertionError('missing native ACK incorrectly admitted the steer')
        except AssertionError as error:
            assert 'initial five native turns not ready' in str(error), error
            assert 'thread-5' in str(error), error
        assert len(probes) == 3 and ticks[0] == .05
    print(json.dumps({'scenario':'initial_turns_barrier',
                      'db_running_not_native_ready':True,
                      'delayed_ack_waited':True,'never_ready_failed_bounded':True}),flush=True)


def token_probe():
    with tempfile.TemporaryDirectory(prefix='telecodex-review-token-') as name:
        root = pathlib.Path(name)
        token = 'synthetic-secret-token'

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers.get('Content-Length', '0')))
                body = json.dumps({'ok': True, 'result': token}).encode()
                self.send_response(200)
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        tokenfile = root / 'bot.token'
        tokenfile.write_text(token)
        tokenfile.chmod(0o600)
        cfg = root / 'local.toml'
        cfg.write_text(f'''db_path="{root}/state.sqlite"
startup_admin_ids=[100]
[telegram]
bot_token_file="{tokenfile}"
api_base="http://127.0.0.1:{server.server_port}"
[codex]
binary="{sys.executable}"
default_cwd="{root}"
import_cli_history=false
import_desktop_history=false
''')
        env = {'PATH': '/usr/bin:/bin', 'HOME': str(root),
               'CODEX_HOME': str(root / 'codex-home'), 'LANG': 'C.UTF-8'}
        try:
            result = subprocess.run([BINARY, str(cfg)], cwd=root, env=env,
                                    capture_output=True, text=True, timeout=5)
            assert result.returncode != 0
            assert 'getMe JSON decode failed' in result.stderr, 'probe did not reach Telegram response decoding'
            assert token not in result.stderr, 'malformed success leaked the bot token'
            print(json.dumps({'scenario': 'malformed_success_token',
                              'exit': result.returncode,
                              'token_in_stderr': token in result.stderr,
                              'stderr': result.stderr.strip()}), flush=True)
        finally:
            server.shutdown()
            server.server_close()


def scenario(mode):
    stalled_steer = mode.startswith('stalled_steer')
    delayed_startup = mode == 'stalled_steer_delayed_startup'
    never_ready = mode == 'stalled_steer_never_ready'
    case_seconds = STALLED_SECONDS if stalled_steer else NORMAL_SECONDS
    broker_batch = mode == 'broker_batch'
    broker_material = mode in ('broker_batch','broker_forwarded','broker_caption','broker_reply')
    retain_commentary = mode.startswith('retained_commentary') or broker_material
    drafts = mode.endswith('_drafts')
    show_unfinished = '_hidden' not in mode and not stalled_steer
    foreign_events = mode.endswith('_foreign_events')
    stream_ended = mode.endswith('_eof')
    final_before_completion = mode.endswith('_continuation')
    commentary_only = mode.endswith('_only')
    empty_messages = '_empty' in mode
    markup_prefix = '_markup' in mode
    commentary = ['First completed progress.', 'Second progress: ' + 'x' * 3800]
    final_answer = 'Final answer.'
    acknowledge_steer = mode == 'accepted_steer'
    missing_binding = mode == 'missing_saved_binding'
    with tempfile.TemporaryDirectory(prefix='telecodex-review-steer-') as name:
        root = pathlib.Path(name)
        started = threading.Event()
        steered = threading.Event()
        rpc = []
        rpc_lock = threading.Lock()
        continuation_state = {}
        began = time.monotonic()
        metadata, metadata_lock = [], threading.Lock()
        native_acks, ack_lock = set(), threading.Lock()
        delayed_release = threading.Event()
        readiness_failures = []
        turn_requests = [0]
        def record(event, **fields):
            with metadata_lock:
                metadata.append({'at': round(time.monotonic() - began, 3),
                                 'event': event, **fields})

        class Native(socketserver.BaseRequestHandler):
            def handle(self):
                try:
                    self.handle_rpc()
                except OSError:
                    if not self.server.stopping.is_set(): raise

            def handle_rpc(self):
                stream = self.request.makefile('rb')
                headers = {}
                while True:
                    line = stream.readline()
                    if line == b'\r\n':
                        break
                    if not line:
                        return
                    if b':' in line:
                        key, value = line.split(b':', 1)
                        headers[key.strip().lower()] = value.strip()
                accept = base64.b64encode(hashlib.sha1(
                    headers[b'sec-websocket-key'] +
                    b'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest())
                self.request.sendall(
                    b'HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n'
                    b'Connection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + b'\r\n\r\n')

                native_thread = f'synthetic-native-thread-{id(self)}'
                native_turn = f'synthetic-native-turn-{id(self)}'
                record('native_connected', connection=id(self))

                def send(value):
                    if 'method' in value and value['method'].startswith(('turn/', 'item/', 'thread/status')):
                        params = value.setdefault('params', {})
                        params.setdefault('threadId', 'synthetic-native-thread')
                        if value['method'].startswith('item/'):
                            params.setdefault('turnId', 'synthetic-native-turn')
                    serialized = json.dumps(value)
                    if stalled_steer:
                        serialized = serialized.replace('synthetic-native-thread', native_thread).replace('synthetic-native-turn', native_turn)
                    data = serialized.encode()
                    header = b'\x81' + (bytes([len(data)]) if len(data) < 126 else
                                         b'\x7e' + struct.pack('!H', len(data)))
                    self.request.sendall(header + data)

                while True:
                    head = stream.read(2)
                    if len(head) != 2:
                        return
                    length = head[1] & 127
                    if length == 126:
                        length = struct.unpack('!H', stream.read(2))[0]
                    elif length == 127:
                        length = struct.unpack('!Q', stream.read(8))[0]
                    mask = stream.read(4) if head[1] & 128 else None
                    data = stream.read(length)
                    if mask:
                        data = bytes(byte ^ mask[i % 4] for i, byte in enumerate(data))
                    if head[0] & 15 == 8:
                        return
                    value = json.loads(data)
                    method, request_id = value.get('method'), value.get('id')
                    record('rpc', connection=id(self), method=method, request_id=request_id)
                    with rpc_lock:
                        rpc.append((method, value.get('params')))
                    if method == 'initialize':
                        send({'id': request_id, 'result': {}})
                    elif method == 'account/rateLimits/read':
                        send({'id': request_id, 'result': {}})
                    elif method in ('thread/start', 'thread/resume'):
                        if missing_binding and method == 'thread/resume':
                            send({'id': request_id, 'error': {'code': -32600,
                                  'message': 'no rollout found for thread id missing-native-context'}})
                        else:
                            send({'id': request_id, 'result': {'thread': {'id': 'synthetic-native-thread'}}})
                            send({'method': 'thread/started', 'params': {'thread': {'id': 'synthetic-native-thread'}}})
                    elif method == 'turn/start':
                        with ack_lock:
                            turn_requests[0] += 1
                            ordinal = turn_requests[0]
                        if (delayed_startup or never_ready) and ordinal == 5:
                            record('delayed_start_waiting', thread=native_thread)
                            if not delayed_release.wait(case_seconds + TEARDOWN_SECONDS): return
                        send({'id': request_id, 'result': {'turn': {'id': 'synthetic-native-turn'}}})
                        with ack_lock:
                            native_acks.add(native_thread)
                        record('native_turn_ack', thread=native_thread)
                        started.set()
                        if retain_commentary:
                            if empty_messages:
                                send({'method':'item/completed','params':{'item':{'type':'agentMessage','id':'empty-first','phase':'commentary','text':''}}})
                                send({'method':'item/completed','params':{'item':{'type':'agentMessage','id':'space-first','phase':'final_answer','text':' \n\t'}}})
                                send({'method':'thread/status/changed','params':{'status':{'type':'idle'}}})
                            for index, text in enumerate(commentary if commentary_only else [*commentary, final_answer]):
                                item_id = f'agent-{index}'
                                send({'method': 'item/started', 'params': {'item': {
                                    'type': 'agentMessage', 'id': item_id}}})
                                if markup_prefix and index == 1:
                                    deadline = time.monotonic() + 8
                                    while time.monotonic() < deadline:
                                        with lock:
                                            published = commentary[0] in permanent.values()
                                        if published: break
                                        time.sleep(.02)
                                    time.sleep(1.2)
                                    send({'method':'item/agentMessage/delta','params':{'itemId':item_id,'delta':'**'}})
                                midpoint = len(text) // 2
                                for delta in (text[:midpoint], text[midpoint:]):
                                    send({'method': 'item/agentMessage/delta', 'params': {
                                        'itemId': item_id, 'delta': delta}})
                                send({'method': 'item/completed', 'params': {'item': {
                                    'type': 'agentMessage', 'id': item_id, 'text': text,
                                    'phase': 'commentary' if index < 2 else 'final_answer'}}})
                                if stream_ended and index == 0:
                                    return
                                if foreign_events and index == 0:
                                    for notification in [
                                        {'method': 'thread/started', 'params': {'thread': {'id': 'foreign-thread'}}},
                                        {'method': 'turn/started', 'params': {'threadId': 'foreign-thread', 'turn': {'id': 'foreign-turn'}}},
                                        {'method': 'item/completed', 'params': {'threadId': 'foreign-thread', 'turnId': 'foreign-turn', 'item': {'type': 'agentMessage', 'phase': 'final_answer', 'text': 'FOREIGN OUTPUT'}}},
                                        {'method': 'turn/completed', 'params': {'threadId': 'foreign-thread', 'turn': {'id': 'foreign-turn', 'status': 'completed'}}},
                                        {'method': 'turn/completed', 'params': {'threadId': 'synthetic-native-thread', 'turn': {'id': 'stale-turn', 'status': 'completed'}}},
                                        {'method': 'thread/status/changed', 'params': {'threadId': 'foreign-thread', 'status': {'type': 'idle'}}},
                                        {'id': 987, 'method': 'item/commandExecution/requestApproval', 'params': {'threadId': 'foreign-thread', 'turnId': 'foreign-turn', 'command': 'synthetic foreign command'}},
                                    ]:
                                        send(notification)
                                    time.sleep(.2)
                                if empty_messages:
                                    send({'method':'item/completed','params':{'item':{'type':'agentMessage','id':f'empty-{index}','phase':'final_answer','text':''}}})
                                if index < 2:
                                    send({'method': 'item/completed', 'params': {'item': {
                                        'type': 'commandExecution', 'command': 'synthetic command',
                                        'status': 'completed', 'aggregatedOutput': 'synthetic tool progress'}}})
                        if final_before_completion:
                            publication_deadline = time.monotonic() + 8
                            while time.monotonic() < publication_deadline:
                                with lock:
                                    published = final_answer in permanent.values()
                                if published:
                                    break
                                time.sleep(.02)
                            with sqlite3.connect(root / 'state.sqlite') as db:
                                continuation_state['turns'] = db.execute('SELECT status FROM turns').fetchall()
                                continuation_state['busy'] = db.execute('SELECT busy FROM sessions').fetchall()
                            with lock:
                                continuation_state['answer_published'] = final_answer in permanent.values()
                            send({'method': 'item/completed', 'params': {'item': {'type': 'collabToolCall', 'id': 'child-result', 'status': 'completed'}}})
                            send({'method': 'item/started', 'params': {'item': {'type': 'agentMessage', 'id': 'continued-answer'}}})
                            send({'method': 'item/agentMessage/delta', 'params': {'delta': 'Continued final answer.'}})
                            send({'method': 'item/completed', 'params': {'item': {'type': 'agentMessage', 'id': 'continued-answer', 'phase': 'final_answer', 'text': 'Continued final answer.'}}})
                        if retain_commentary:
                            send({'method': 'turn/completed', 'params': {'turn': {
                                'id': 'synthetic-native-turn', 'status': 'completed'}}})
                        if steered.is_set() and not stalled_steer:
                            send({'method': 'turn/completed', 'params': {'turn': {
                                'id': 'synthetic-native-turn', 'status': 'failed',
                                'error': {'message': 'synthetic later failure'}}}})
                    elif method == 'turn/steer':
                        steered.set()
                        if stalled_steer:
                            continue
                        if acknowledge_steer:
                            send({'id': request_id, 'result': {'turnId': 'synthetic-native-turn'}})
                        time.sleep(.1)
                        send({'method': 'turn/completed', 'params': {'turn': {
                            'id': 'synthetic-native-turn', 'status': 'failed',
                            'error': {'message': 'synthetic failure after accepting input'}}}})

        native = OwnedNativeServer(('127.0.0.1', 0), Native)
        threading.Thread(target=native.serve_forever, daemon=True).start()
        fake = root / 'codex'
        fake.write_text(proxy_source(native.server_address[1], case_seconds + TEARDOWN_SECONDS))
        fake.chmod(0o700)
        polls, message_id = 0, 30
        downloads = []
        permanent, outbound, methods, empty_rejected = {}, [], [], []
        lock = threading.Lock()

        def update(number, text):
            return {'update_id': number, 'message': {'message_id': number,
                    'message_thread_id': 7,
                    'from': {'id': 100, 'is_bot': False, 'first_name': 'Synthetic'},
                    'chat': {'id': 100, 'type': 'private'}, 'text': text}}

        def batch_update():
            first = update(1, '/stop')['message']
            first['forward_origin'] = {'type':'hidden_user','sender_user_name':'Quoted source'}
            if mode == 'broker_forwarded': return {'update_id':1,'message':first}
            if mode == 'broker_caption':
                del first['text']; first.pop('forward_origin'); first['caption'] = '/new'
                return {'update_id':1,'message':first}
            if mode == 'broker_reply':
                first.pop('forward_origin'); first['reply_to_message'] = {'message_id':80,'text':'/new'}
                return {'update_id':1,'message':first}
            first['media_group_id'] = 'album-1'
            second = update(2, 'unused')['message']
            del second['text']
            second.update(caption='/new', media_group_id='album-1', document={'file_id':'owned-fixture','file_name':'notes.txt','mime_type':'text/plain'})
            return {'update_id':1,'message':first,'brazikai_batch':{'version':1,'batch_id':'synthetic-release','messages':[first,second]}}

        class Telegram(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                assert self.path.endswith('/files/notes.txt'), self.path
                data = b'Synthetic batch attachment'
                downloads.append(self.path)
                self.send_response(200); self.send_header('Content-Length',str(len(data))); self.end_headers(); self.wfile.write(data)

            def do_POST(self):
                nonlocal polls, message_id
                payload = json.loads(self.rfile.read(int(self.headers.get('Content-Length', '0'))) or b'{}')
                method = self.path.rsplit('/', 1)[-1]
                with lock:
                    methods.append(method)
                if method == 'getMe':
                    result = {'id': 123, 'is_bot': True, 'first_name': 'Fixture',
                              'username': 'FixtureBot', 'has_topics_enabled': True}
                elif method == 'getUpdates':
                    with lock:
                        polls += 1
                        poll = polls
                    if stalled_steer and poll <= 4: record('poll', number=poll)
                    if poll == 1:
                        result = [batch_update()] if broker_material else [update(1, '/status' if missing_binding else 'first human input')]
                        if stalled_steer:
                            result = [dict(update(n, 'first human input'), message=dict(update(n, 'first human input')['message'], message_thread_id=6+n, chat={'id':99+n,'type':'private'})) for n in range(1,6)]
                    elif poll == 2 and broker_material:
                        result = [batch_update()]  # Identical virtual update replay before offset acknowledgement.
                    elif poll == 2 and not retain_commentary:
                        if missing_binding:
                            changed = inject_missing_binding(root / 'state.sqlite')
                            assert changed == 1
                        elif stalled_steer:
                            def acknowledgements():
                                with ack_lock: return set(native_acks)
                            def pending(rows, acknowledged):
                                with ack_lock:
                                    waiting = turn_requests[0] == 5 and len(native_acks) == 4
                                if delayed_startup and waiting:
                                    record('release_delayed_start', durable_rows=len(rows))
                                    delayed_release.set()
                            try:
                                wait_for_initial_turns(root / 'state.sqlite', acknowledgements,
                                                       on_pending=pending)
                                record('five_native_ready', count=len(acknowledgements()))
                            except AssertionError as error:
                                readiness_failures.append(str(error))
                                record('readiness_failed', detail=str(error))
                                result = []
                                data = json.dumps({'ok':True,'result':result}).encode()
                                self.send_response(200); self.send_header('Content-Length',str(len(data))); self.end_headers()
                                try: self.wfile.write(data)
                                except (BrokenPipeError, ConnectionResetError): pass
                                return
                        else:
                            assert started.wait(12), 'first native turn did not start'
                        result = [update(6 if stalled_steer else 2, 'second human input')]
                    elif poll == 3 and stalled_steer:
                        if readiness_failures:
                            result = []  # A failed startup must not start another phase or delay teardown.
                        elif not steered.wait(READINESS_SECONDS):
                            readiness_failures.append('native steer was not observed')
                            result = []
                        else:
                            result = [dict(update(7, '/status'), message=dict(update(7, '/status')['message'], message_thread_id=8, chat={'id':101,'type':'private'})),
                                      update(8, '/status')]
                    else:
                        time.sleep(.15)
                        result = []
                elif method == 'getFile':
                    assert payload['file_id'] == 'owned-fixture'
                    result = {'file_path':'files/notes.txt'}
                elif method in ('sendMessage', 'editMessageText'):
                    if not html.unescape(re.sub(r'<[^>]*>', '', payload['text'])).strip():
                        empty_rejected.append(method)
                        data=json.dumps({'ok':False,'error_code':400,'description':'Bad Request: text must be non-empty'}).encode()
                        self.send_response(400);self.send_header('Content-Length',str(len(data)));self.end_headers();self.wfile.write(data);return
                    with lock:
                        if method == 'sendMessage':
                            message_id += 1
                            target_id = message_id
                        else:
                            target_id = payload['message_id']
                        permanent[target_id] = html.unescape(payload['text'])
                        outbound.append((method, target_id, permanent[target_id]))
                    result = {'message_id': target_id, 'chat': {'id': 100, 'type': 'private'}, 'message_thread_id': payload.get('message_thread_id', 7)}
                else:
                    result = True
                data = json.dumps({'ok': True, 'result': result}).encode()
                self.send_response(200)
                self.send_header('Content-Length', str(len(data)))
                self.end_headers()
                try:
                    self.wfile.write(data)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def log_message(self, *args):
                pass

        telegram = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Telegram)
        threading.Thread(target=telegram.serve_forever, daemon=True).start()
        token = root / 'bot.token'
        token.write_text('synthetic-secret')
        token.chmod(0o600)
        cfg = root / 'local.toml'
        cfg.write_text(f'''db_path="{root}/state.sqlite"
startup_admin_ids=[100]
poll_timeout_seconds=1
edit_debounce_ms=100
[telegram]
bot_token_file="{token}"
api_base="http://127.0.0.1:{telegram.server_port}"
trusted_broker={str(broker_material).lower()}
use_message_drafts={str(drafts).lower()}
show_unfinished_messages={str(show_unfinished).lower()}
[codex]
binary="{fake}"
default_cwd="{root}"
shared_app_server=true
auto_attach_latest_history=false
import_cli_history=false
import_desktop_history=false
''')
        env = {'PATH': '/usr/bin:/bin', 'HOME': str(root),
               'CODEX_HOME': str(root / 'codex-home'), 'LANG': 'C.UTF-8', 'RUST_LOG': 'warn'}
        process = subprocess.Popen([BINARY, str(cfg)], cwd=root, env=env,
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        rows, sessions = [], []
        polling_while_steering = False
        other_topic_while_steering = False
        deadline = time.monotonic() + case_seconds
        try:
            while time.monotonic() < deadline and process.poll() is None:
                try:
                    with sqlite3.connect(root / 'state.sqlite') as db:
                        rows = db.execute('SELECT update_id,status,turn_id FROM incoming_updates ORDER BY update_id').fetchall()
                        sessions = db.execute('SELECT codex_thread_id FROM sessions').fetchall()
                    if stalled_steer:
                        if readiness_failures: break
                        states = dict((id, status) for id, status, _ in rows)
                        if states.get(6) == 'steering':
                            polling_while_steering |= polls >= 4
                            other_topic_while_steering |= states.get(7) == 'handled'
                        if states.get(6) == 'undetermined' and states.get(8) == 'handled':
                            break
                    if stream_ended and rows and rows[0][1] == 'undetermined':
                        with lock:
                            failure_published = any('Не удалось подтвердить состояние запроса.' in text for text in permanent.values())
                        if failure_published:
                            break
                    if retain_commentary and rows == [(1, 'settled', 1)]:
                        break
                    if len(rows) == 2:
                        if missing_binding and rows[1][1] == 'undetermined':
                            break
                        if not missing_binding and rows[0][1] == 'undetermined' and rows[1][1] in ('handled', 'undetermined', 'settled'):
                            break
                except sqlite3.Error:
                    pass
                time.sleep(.1)
            process.send_signal(signal.SIGINT)
            out, err = process.communicate(timeout=5)
            with rpc_lock:
                starts = [p['input'][0]['text'] for m, p in rpc if m == 'turn/start']
                steers = [p['input'][0]['text'] for m, p in rpc if m == 'turn/steer']
                threads = [m for m, p in rpc if m in ('thread/start', 'thread/resume')]
            if stalled_steer:
                print(json.dumps({'scenario':mode, 'timing_metadata':metadata, 'rows':rows, 'polls':polls}), flush=True)
                if never_ready:
                    assert readiness_failures and 'initial five native turns not ready' in readiness_failures[0], readiness_failures
                    assert len(rows) == 5 and not steers and len(starts) == 5, (rows, starts, steers)
                    assert not any(event['event'] == 'five_native_ready' for event in metadata)
                    print(json.dumps({'scenario':mode,'readiness_failed_before_second_input':True,'no_steer_or_replay':True}),flush=True)
                    return
                assert not readiness_failures, readiness_failures
                if delayed_startup:
                    order = [event['event'] for event in metadata]
                    assert order.index('delayed_start_waiting') < order.index('release_delayed_start'), order
                assert polling_while_steering, (rows, polls, out[-1800:], err)
                assert other_topic_while_steering, (rows, out[-1800:], err)
                assert dict((id, status) for id, status, _ in rows) == {**dict.fromkeys(range(1,6),'started'),6:'undetermined',7:'handled',8:'handled'}, rows
                assert starts == ['first human input'] * 5 and steers == ['second human input'], (starts, steers)
                assert len(set(thread for thread, in sessions)) == 5, sessions
                print(json.dumps({'scenario':mode, 'active_topics':5, 'polling_continued':True, 'other_topic_responded':True,
                                  'same_topic_controls_recovered':True, 'uncertain_input_not_replayed':True}), flush=True)
                return
            if stream_ended:
                with sqlite3.connect(root / 'state.sqlite') as db:
                    assert db.execute('SELECT status FROM turns').fetchall() == [('failed',)]
                    assert db.execute('SELECT busy FROM sessions').fetchall() == [(0,)]
                assert sessions == [('synthetic-native-thread',)], sessions
                assert len(starts) == 1 and not steers
                assert len(rows) == 1 and rows[0][1] == 'undetermined', rows
                with lock:
                    assert commentary[0] in permanent.values()
                    assert any('Не удалось подтвердить состояние запроса.' in text for text in permanent.values())
                print(json.dumps({'scenario': mode, 'success_not_fabricated': True, 'input_preserved': True, 'exit': process.returncode}), flush=True)
                return
            if broker_material:
                assert rows == [(1, 'settled', 1)], (rows, err)
                assert len(starts) == 1 and not steers, (starts, steers)
                if broker_batch: assert '/stop' in starts[0] and '/new' in starts[0] and 'Quoted source' in starts[0], starts
                else: assert ('/new' if mode == 'broker_caption' else '/stop') in starts[0], starts
                assert len(downloads) == (1 if broker_batch else 0), downloads
                with sqlite3.connect(root / 'state.sqlite') as db:
                    assert db.execute('SELECT count(*) FROM turns').fetchone()[0] == 1
                print(json.dumps({'scenario':mode,'native_turns':1,'attachment_downloads':len(downloads),'commands_not_executed':True,'replay_not_redispatched':True}),flush=True)
                return
            if retain_commentary:
                assert rows == [(1, 'settled', 1)], (mode, rows, {'empty_rejected':empty_rejected,'failures':[text for text in permanent.values() if text.startswith('Не удалось подтвердить состояние запроса.')]}, err)
                assert not empty_rejected, (mode,empty_rejected)
                with lock:
                    messages = [text for text in permanent.values()
                                if not text.startswith("Current Codex session:")]
                    edits = list(outbound)
                    sent_methods = list(methods)
                if not show_unfinished:
                    assert 'sendMessageDraft' not in sent_methods, (mode, sent_methods)
                    assert 'editMessageText' not in sent_methods, (mode, edits)
                assert len(messages) == (3 if commentary_only else 5 if final_before_completion else 4), (mode, messages)
                assert messages[0] == commentary[0], (mode, messages[0])
                assert sum(text.count('x') for text in messages[1:3]) == 3800
                assert messages[1].startswith('Second progress: ')
                if not commentary_only:
                    assert messages[3] == final_answer, (mode, messages[3])
                expected_finals = 0 if commentary_only else 1
                assert sum(text == final_answer for text in messages) == expected_finals
                first_commit = next(i for i, (_, _, text) in enumerate(edits)
                                    if text == commentary[0])
                first_id = edits[first_commit][1]
                assert all(target != first_id for _, target, _ in edits[first_commit + 1:])
                with sqlite3.connect(root / 'state.sqlite') as db:
                    assert db.execute('select status,assistant_text from turns').fetchall() == [
                        ('completed', commentary[-1] if commentary_only else 'Continued final answer.' if final_before_completion else final_answer)]
                if foreign_events:
                    assert sessions == [('synthetic-native-thread',)], sessions
                    assert all(method is not None for method, _ in rpc), 'answered a foreign server request'
                if final_before_completion:
                    assert continuation_state == {'turns': [('running',)], 'busy': [(1,)], 'answer_published': True}, continuation_state
                    assert messages[-1] == 'Continued final answer.', messages
                    assert len(starts) == 1 and not steers, (starts, steers)
                print(json.dumps({'scenario': mode, 'permanent_message_count': len(messages),
                                  'first_commentary_preserved': True,
                                  'long_commentary_characters': 3800,
                                  'final_answer_count': expected_finals, 'exit': process.returncode}), flush=True)
                return
            assert len(rows) == 2, (mode, rows)
            assert rows[1][1] == 'undetermined', (mode, rows)
            if missing_binding:
                assert sessions == [('missing-native-context',)], sessions
                assert threads == ['thread/resume'], threads
                assert starts == [], starts
                assert steers == [], steers
            else:
                assert rows[0][1] == 'undetermined', rows
                assert rows[1][2] == rows[0][2] and rows[1][2] is not None, rows
                assert sessions == [('synthetic-native-thread',)], sessions
                assert starts == ['first human input'], starts
                assert steers == ['second human input'], steers
            print(json.dumps({'scenario': mode, 'updates': rows, 'session_bindings': sessions,
                              'native_thread_methods': threads,
                              'native_turn_start_inputs': starts, 'native_steer_inputs': steers,
                              'exit': process.returncode, 'log_tail': err[-400:]}), flush=True)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            telegram.shutdown()
            telegram.server_close()
            native.stopping.set()
            delayed_release.set()
            native.shutdown()
            native.close_active()
            native.server_close()
            assert not native.active, 'fixture server sockets survived teardown'


if __name__ == '__main__':
    missing_binding_barrier_probe()
    initial_turns_barrier_probe()
    print(json.dumps({'scenario':'proxy_lifetime', **transport_probe()}),flush=True)
    if len(sys.argv) > 2:
        for mode in sys.argv[2:]:
            scenario(mode)
    else:
        token_probe()
        for mode in ['broker_batch','broker_forwarded','broker_caption','broker_reply', 'stalled_steer','stalled_steer_delayed_startup','stalled_steer_never_ready', 'accepted_steer', 'unacknowledged_steer', 'missing_saved_binding',
                     'retained_commentary_drafts', 'retained_commentary_preview',
                     'retained_commentary_only', 'retained_commentary_hidden',
                     'retained_commentary_hidden_drafts', 'retained_commentary_hidden_only',
                     'retained_commentary_empty_drafts', 'retained_commentary_empty_hidden', 'retained_commentary_markup_preview',
                     'retained_commentary_foreign_events', 'retained_commentary_continuation', 'retained_commentary_eof']:
            scenario(mode)
