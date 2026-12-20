#!/usr/bin/env python3
"""Compiled native + owned fake provider/broker; no live credentials or model calls.

Usage: python3 -B tests/delivery_io.py /absolute/telecodex [scenario ...]
"""
import base64
import collections
import email.parser
import email.policy
import hashlib
import html
import http.server
import json
import pathlib
import socket
import socketserver
import sqlite3
import struct
import subprocess
import sys
import tempfile
import threading
import time
from ingress_transport import OwnedNativeServer, proxy_source

BINARY = str(pathlib.Path(sys.argv[1]).resolve())


def wait_for(predicate, seconds=35):
    until = time.monotonic() + seconds
    last = None
    while time.monotonic() < until:
        try:
            last = predicate()
            if last:
                return last
        except sqlite3.Error:
            pass
        time.sleep(.025)
    raise AssertionError(f'fixture condition timed out: {last!r}')


def run(mode):
    with tempfile.TemporaryDirectory(prefix='telecodex-delivery-') as name:
        root = pathlib.Path(name)
        starts, steers, calls, sends, lookups = [], [], [], [], []
        receipts, attempts, failures = {}, collections.Counter(), []
        started, first_steer, terminal = threading.Event(), threading.Event(), threading.Event()
        lock = threading.Lock()
        long_text = 'Long answer: ' + 'x' * 1800
        legacy_unknown = mode == 'legacy_unknown'
        unknown_case = mode in ('unknown', 'timeout', 'partial', 'artifact_failure', 'final_failure', 'legacy_unknown')
        two_scopes = mode == 'scopes'
        rpc_hold = mode == 'rpc_hold'
        boundary_hold = mode in ('source_out_symlink', 'source_parent_symlink', 'archive_parent_symlink', 'archive_parent_race')
        original_sources, outside_canaries, saved_archives = [], [], []
        boundary_changed = threading.Event()
        hold_message = 'Запрос сохранён. Передача приостановлена; проверьте /status. Повторять задачу не нужно.'

        class Native(socketserver.BaseRequestHandler):
            def handle(self):
                try:
                    self.rpc()
                except OSError:
                    if not self.server.stopping.is_set():
                        raise
                except Exception as error:
                    failures.append(repr(error))

            def rpc(self):
                stream = self.request.makefile('rb')
                headers = {}
                while True:
                    line = stream.readline()
                    if not line:
                        return
                    if line == b'\r\n':
                        break
                    if b':' in line:
                        key, value = line.split(b':', 1)
                        headers[key.strip().lower()] = value.strip()
                accept = base64.b64encode(hashlib.sha1(headers[b'sec-websocket-key'] + b'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest())
                self.request.sendall(b'HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + b'\r\n\r\n')
                thread = f'fixture-thread-{id(self)}'
                turn = f'fixture-turn-{id(self)}'
                local_steers = 0

                def send(value):
                    data = json.dumps(value).encode()
                    head = b'\x81' + (bytes([len(data)]) if len(data) < 126 else b'\x7e' + struct.pack('!H', len(data)))
                    self.request.sendall(head + data)

                def item(identity, text, phase='commentary'):
                    send({'method': 'item/completed', 'params': {'threadId': thread, 'turnId': turn, 'item': {'id': identity, 'type': 'agentMessage', 'phase': phase, 'text': text}}})

                def finish():
                    item('same-event', 'same text')  # Duplicate native event must not send twice.
                    item('different-event', 'same text')  # Different identity, identical text is valid.
                    item('final', long_text, 'final_answer')
                    if mode == 'provider_unknown':
                        return False  # Real EOF without authoritative terminal.
                    send({'method': 'turn/completed', 'params': {'threadId': thread, 'turn': {'id': turn, 'status': 'completed'}}})
                    terminal.set()
                    return True

                while True:
                    head = stream.read(2)
                    if len(head) != 2 or head[0] & 15 == 8:
                        return
                    size = head[1] & 127
                    if size == 126:
                        size = struct.unpack('!H', stream.read(2))[0]
                    elif size == 127:
                        size = struct.unpack('!Q', stream.read(8))[0]
                    mask = stream.read(4) if head[1] & 128 else None
                    data = stream.read(size)
                    if mask:
                        data = bytes(b ^ mask[n % 4] for n, b in enumerate(data))
                    value = json.loads(data)
                    method, identity = value.get('method'), value.get('id')
                    if method == 'initialize':
                        send({'id': identity, 'result': {}})
                    elif method in ('thread/start', 'thread/resume'):
                        send({'id': identity, 'result': {'thread': {'id': thread}}})
                    elif method == 'account/rateLimits/read':
                        send({'id': identity, 'result': {}})
                    elif method == 'turn/start':
                        with lock:
                            starts.append(value['params'])
                        if rpc_hold:
                            send({'id': identity, 'error': {'code': -12345, 'message': hold_message, 'data': {'private_contract': 'diagnostic-only'}}})
                            continue
                        send({'id': identity, 'result': {'turn': {'id': turn}}})
                        send({'method': 'turn/started', 'params': {'threadId': thread, 'turn': {'id': turn}}})
                        # Output bytes exist before Telegram delivery. All paths are fixture-owned.
                        for output in list(root.glob('.telecodex/turns/*/out')):
                            (output / 'answer.txt').write_bytes(b'durable produced file')
                            original = output / 'answer.txt'
                            if mode == 'source_out_symlink':
                                outside = root / 'outside-source'
                                outside.mkdir()
                                canary = outside / 'private-canary.txt'
                                canary.write_bytes(b'private fixture canary')
                                saved = output.with_name('original-output')
                                output.rename(saved)
                                original = saved / 'answer.txt'
                                output.symlink_to(outside, target_is_directory=True)
                                outside_canaries.append(canary)
                                boundary_changed.set()
                            elif mode == 'source_parent_symlink':
                                parent = output.parent.parent
                                saved = parent.with_name('turns-before-swap')
                                parent.rename(saved)
                                original = saved / output.parent.name / 'out/answer.txt'
                                outside = root / 'outside-source-parent'
                                redirected = outside / output.parent.name / 'out'
                                redirected.mkdir(parents=True)
                                canary = redirected / 'private-canary.txt'
                                canary.write_bytes(b'private fixture canary')
                                parent.symlink_to(outside, target_is_directory=True)
                                outside_canaries.append(canary)
                                boundary_changed.set()
                            elif mode == 'archive_parent_symlink':
                                outside = root / 'outside-archive'
                                outside.mkdir()
                                canary = outside / 'private-canary.txt'
                                canary.write_bytes(b'private fixture canary')
                                (root / '.telecodex/outputs').symlink_to(outside, target_is_directory=True)
                                outside_canaries.append(canary)
                                boundary_changed.set()
                            original_sources.append(original)
                        item('same-event', 'same text')
                        started.set()
                        if two_scopes:
                            if not finish():
                                return
                    elif method == 'turn/steer':
                        with lock:
                            steers.append(value['params'])
                        local_steers += 1
                        send({'id': identity, 'result': {'turnId': turn}})
                        first_steer.set()
                        if local_steers == 2 and not finish():
                            return
                    elif method == 'turn/interrupt':
                        failures.append('UI failure interrupted provider')

        native = OwnedNativeServer(('127.0.0.1', 0), Native)
        threading.Thread(target=native.serve_forever, daemon=True).start()
        fake = root / 'fake-provider'
        fake.write_text(proxy_source(native.server_address[1], 70))
        fake.chmod(0o700)
        polls = [0]
        message_counter = [50]

        def update(number, text, topic=7):
            return {'update_id': number, 'message': {'message_id': number, 'message_thread_id': topic, 'from': {'id': 100, 'is_bot': False, 'first_name': 'Fixture'}, 'chat': {'id': 100, 'type': 'private'}, 'text': text}}

        class Broker(http.server.BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def reply(self, value):
                data = json.dumps({'ok': True, 'result': value}).encode()
                try:
                    self.send_response(200)
                    self.send_header('Content-Length', str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def do_POST(self):
                raw = self.rfile.read(int(self.headers.get('Content-Length', 0)))
                method = self.path.rsplit('/', 1)[-1]
                upload = {}
                if 'multipart/form-data' in self.headers.get('Content-Type', ''):
                    parts = email.parser.BytesParser(policy=email.policy.default).parsebytes(b'Content-Type: ' + self.headers['Content-Type'].encode() + b'\r\n\r\n' + raw)
                    body = {}
                    for part in parts.iter_parts():
                        field = part.get_param('name', header='Content-Disposition')
                        if part.get_filename():
                            upload[field] = (part.get_filename(), part.get_payload(decode=True))
                        else:
                            body[field] = part.get_payload(decode=True).decode()
                    body['chat_id'] = int(body['chat_id'])
                    if 'message_thread_id' in body:
                        body['message_thread_id'] = int(body['message_thread_id'])
                    body['brazikai_delivery'] = json.loads(body['brazikai_delivery'])
                else:
                    body = json.loads(raw or b'{}')
                # Qualify the fixture's legacy output against its durable local intent;
                # no proof is present on the actual HTTP body in legacy mode.
                if legacy_unknown and method == 'sendMessage' and body.get('text') == 'same text':
                    digest = hashlib.sha256(json.dumps(body, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()).hexdigest()
                    with sqlite3.connect(root / 'state.sqlite') as db:
                        proofs = [json.loads(row[0]) for row in db.execute("SELECT proof FROM delivery_ops WHERE state='sending'")]
                    exact = [proof for proof in proofs if proof['payload_sha256'] == digest]
                    assert len(exact) == 1, exact
                    body['brazikai_delivery'] = exact[0]
                with lock:
                    calls.append((method, body))
                if method == 'getMe':
                    self.reply({'id': 123, 'is_bot': True, 'first_name': 'Fixture', 'has_topics_enabled': True})
                elif method == 'brazikaiDeliveryCapabilities':
                    self.reply({'protocol': 'brazikai-delivery', 'schema': 1, 'operation_receipts': True, 'receipt_lookup': True, 'file_uploads': True})
                elif method == 'getUpdates':
                    polls[0] += 1
                    poll = polls[0]
                    if poll == 1:
                        self.reply([update(1, 'start')] + ([update(2, 'other scope', 8)] if two_scopes else []))
                    elif poll == 2 and not two_scopes and not rpc_hold:
                        assert started.wait(10)
                        self.reply([update(2, 'steer one')])
                    elif poll == 3 and not two_scopes and not rpc_hold:
                        assert first_steer.wait(10)
                        self.reply([update(3, 'steer two')])
                    else:
                        time.sleep(.1)
                        self.reply([])
                elif method == 'brazikaiDeliveryReceipt':
                    proof = body['brazikai_delivery']
                    with lock:
                        lookups.append(proof['op_id'])
                        receipt = receipts.get(proof['op_id'])
                    self.reply({'schema': 1, 'op_id': proof['op_id'], 'state': 'known' if receipt else 'unknown', **({'message': receipt} if receipt else {})})
                elif method == 'sendChatAction' and mode == 'archive_parent_race' and body.get('action') == 'upload_document' and not boundary_changed.is_set():
                    # Snapshot and operation intent already exist. Replace the
                    # archive ancestor during an actual HTTP await before upload.
                    parent = root / '.telecodex/outputs'
                    saved = parent.with_name('outputs-before-swap')
                    parent.rename(saved)
                    outside = root / 'outside-archive-race'
                    outside.mkdir()
                    for archive in saved.iterdir():
                        assert archive.is_dir()
                        saved_archives.append(archive)
                        replacement = outside / archive.name
                        replacement.mkdir()
                        canary = replacement / 'answer.txt'
                        canary.write_bytes(b'private fixture canary')
                        outside_canaries.append(canary)
                    parent.symlink_to(outside, target_is_directory=True)
                    boundary_changed.set()
                    self.reply(True)
                elif 'brazikai_delivery' in body:
                    proof = body.pop('brazikai_delivery')
                    operation = proof['op_id']
                    if upload:
                        field, (filename, data) = next(iter(upload.items()))
                        manifest = {'field': field, 'filename': filename, 'size': len(data), 'sha256': hashlib.sha256(data).hexdigest()}
                        assert proof['file_manifest'] == manifest
                        body[field] = {k: v for k, v in manifest.items() if k != 'field'}
                    assert hashlib.sha256(json.dumps(body, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()).hexdigest() == proof['payload_sha256']
                    # Broker qualifies against immutable native row and scope, never trusts arbitrary proof IDs.
                    with sqlite3.connect(root / 'state.sqlite') as db:
                        row = db.execute('SELECT proof,state FROM delivery_ops WHERE op_id=?', (operation,)).fetchone()
                        assert row and json.loads(row[0]) == proof and row[1] == 'sending', row
                        assert db.execute('SELECT chat_id,thread_id FROM sessions WHERE id=?', (proof['session_id'],)).fetchone() == (proof['chat_id'], proof['message_thread_id'])
                    with lock:
                        attempts[operation] += 1
                        message_counter[0] += 1
                        message = {'message_id': message_counter[0], 'chat': {'id': proof['chat_id'], 'type': 'private'}, 'message_thread_id': proof['message_thread_id']}
                        sends.append((proof.copy(), body.copy()))
                    target_failure = ((mode in ('unknown', 'timeout', 'legacy_unknown') and proof['item_id'] == 'same-event')
                                      or (mode == 'partial' and proof['item_id'] == 'final' and proof['chunk_index'] == 1)
                                      or (mode == 'final_failure' and proof['item_id'] == 'final')
                                      or (mode == 'artifact_failure' and upload))
                    if not target_failure:
                        with lock:
                            receipts[operation] = message
                    lost = mode == 'lost' and proof['item_id'] == 'same-event'
                    if target_failure or lost:
                        if proof['item_id'] == 'same-event':
                            assert terminal.wait(8), 'provider stalled behind output IO'
                        if mode == 'timeout' and proof['item_id'] == 'same-event':
                            time.sleep(15.5)  # Actual native HTTP timeout, provider already completed.
                        try:
                            self.connection.shutdown(socket.SHUT_RDWR)
                        except OSError:
                            pass
                        self.connection.close()
                        return
                    self.reply(message)
                elif method in ('sendMessage', 'editMessageText'):
                    message_counter[0] += 1
                    self.reply({'message_id': body.get('message_id',message_counter[0]), 'chat': {'id': body['chat_id'], 'type': 'private'}, 'message_thread_id': body.get('message_thread_id', 7)})
                else:
                    self.reply(True)

        broker = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Broker)
        threading.Thread(target=broker.serve_forever, daemon=True).start()
        config = root / 'config.toml'
        config.write_text(f'''db_path='{root}/state.sqlite'
startup_admin_ids=[100]
poll_timeout_seconds=1
edit_debounce_ms=1
max_text_chunk=500
[telegram]
bot_token='synthetic-output-token'
api_base='http://127.0.0.1:{broker.server_port}'
trusted_broker=true
delivery_v1={str(not legacy_unknown).lower()}
show_unfinished_messages=false
[codex]
binary='{fake}'
default_cwd='{root}'
shared_app_server=true
auto_attach_latest_history=false
import_cli_history=false
import_desktop_history=false
''')
        environment = {'PATH': '/usr/bin:/bin', 'HOME': str(root), 'CODEX_HOME': str(root / 'codex-home'), 'LANG': 'C.UTF-8', 'RUST_LOG': 'warn'}
        process = subprocess.Popen([BINARY, str(config)], cwd=root, env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            def finished():
                with sqlite3.connect(root / 'state.sqlite') as db:
                    turns = db.execute('SELECT status FROM turns').fetchall()
                    outputs = db.execute('SELECT provider_state,delivery_state,archive_path,manifest,delivery_finished_at FROM produced_outputs').fetchall()
                    return (turns, outputs) if len(turns) == (2 if two_scopes else 1) and all(t[0] != 'running' for t in turns) and all(o[4] for o in outputs) else None
            turns, outputs = wait_for(finished)
            if mode not in ('provider_unknown', 'rpc_hold'):
                assert all(t == ('completed',) for t in turns), (mode, turns)
                assert all(o[0] == 'completed' for o in outputs), outputs
                assert terminal.is_set()
            else:
                assert turns == [('failed',)] and outputs[0][0] == 'unknown', (turns, outputs)
                with sqlite3.connect(root / 'state.sqlite') as db:
                    assert set(r[0] for r in db.execute('SELECT status FROM incoming_updates')) == {'undetermined'}
            assert len(starts) == (2 if two_scopes else 1), starts
            assert len(steers) == (0 if two_scopes or rpc_hold else 2), steers
            assert not failures, failures
            for _, _, archive, manifest, _ in outputs:
                if not rpc_hold and not boundary_hold:
                    assert pathlib.Path(archive, 'answer.txt').read_bytes() == b'durable produced file'
                    assert json.loads(manifest)[0]['size'] == len(b'durable produced file')
            if boundary_hold:
                assert boundary_changed.is_set(), 'fixture boundary swap never occurred'
                assert original_sources and all(path.read_bytes() == b'durable produced file' for path in original_sources), original_sources
                assert outside_canaries and all(path.read_bytes() == b'private fixture canary' for path in outside_canaries), outside_canaries
                assert not any(proof.get('file_manifest') for proof, _ in sends), 'directory boundary hold attempted an artifact upload'
                assert all(output[1] != 'known' for output in outputs), outputs
                if mode == 'archive_parent_race':
                    assert saved_archives and all((path / 'answer.txt').read_bytes() == b'durable produced file' for path in saved_archives)
                else:
                    assert all(json.loads(output[3]) == [] for output in outputs), outputs
            if rpc_hold:
                ui = [html.unescape(body.get('text','')) for method,body in calls if method == 'sendMessage']
                assert hold_message in ui, ui
                assert all('12345' not in text and 'private_contract' not in text for text in ui), ui
                with sqlite3.connect(root / 'state.sqlite') as db:
                    diagnostic = db.execute('SELECT execution_diagnostic FROM produced_outputs').fetchone()[0]
                    assert '12345' in diagnostic and 'private_contract' in diagnostic, diagnostic
            assert all(n == 1 for n in attempts.values()), attempts
            per_item = collections.Counter(proof['item_id'] for proof, _ in sends)
            assert per_item['same-event'] == (0 if rpc_hold else 2 if two_scopes else 1), per_item
            assert per_item['different-event'] == (0 if legacy_unknown or rpc_hold else 2 if two_scopes else 1), per_item
            if mode == 'lost':
                assert len(lookups) == 1 and attempts[lookups[0]] == 1
                with sqlite3.connect(root / 'state.sqlite') as db:
                    assert db.execute('SELECT count(*) FROM delivery_ops WHERE state!=\'known\'').fetchone() == (0,)
            if mode == 'partial':
                chunks = [proof['chunk_index'] for proof, _ in sends if proof['item_id'] == 'final']
                assert chunks == [0, 1], chunks
            if two_scopes:
                assert {proof['message_thread_id'] for proof, _ in sends} == {7, 8}
            if unknown_case:
                assert any(o[1] != 'known' for o in outputs)
            # Restart the exact native DB: no automatic replay of model or output operations.
            process.terminate()
            process.communicate(timeout=10)
            before = len(sends), len(starts)
            process = subprocess.Popen([BINARY, str(config)], cwd=root, env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            poll_before = polls[0]
            wait_for(lambda: polls[0] >= poll_before + 3, 10)
            assert (len(sends), len(starts)) == before
            if boundary_hold:
                assert all(path.read_bytes() == b'durable produced file' for path in original_sources)
                assert all(path.read_bytes() == b'private fixture canary' for path in outside_canaries)
            with sqlite3.connect(root / 'state.sqlite') as db:
                states = dict(db.execute('SELECT op_id,state FROM delivery_ops'))
                for operation in attempts:
                    assert states[operation] == ('known' if operation in receipts else 'unknown'), states
            print(json.dumps({'scenario': mode, 'provider_starts': len(starts), 'accepted_steers': len(steers), 'operation_attempts': len(attempts), 'read_only_lookups': len(lookups), 'restart_no_resubmit': True, 'files_preserved': not rpc_hold, 'human_error_without_code_data': rpc_hold or None, 'directory_boundary_held': boundary_hold or None}), flush=True)
        finally:
            if process.poll() is None:
                process.terminate()
            _, stderr = process.communicate(timeout=10)
            if process.returncode not in (0, -15) or sys.exc_info()[0]:
                print(stderr[-6000:], file=sys.stderr)
                print('RPC starts', starts, 'HTTP', [m for m, _ in calls[:25]], 'provider errors', failures, file=sys.stderr)
            broker.shutdown()
            broker.server_close()
            native.stopping.set()
            native.close_active()
            native.shutdown()
            native.server_close()
            assert not native.active


if __name__ == '__main__':
    for scenario in sys.argv[2:] or ['lost', 'timeout', 'unknown', 'partial', 'artifact_failure', 'final_failure', 'scopes', 'provider_unknown', 'legacy_unknown', 'rpc_hold']:
        run(scenario)
