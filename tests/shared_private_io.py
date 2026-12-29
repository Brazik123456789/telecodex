#!/usr/bin/env python3
"""Exercise opt-in DM sharing with native SQLite, loopback Telegram and synthetic Codex."""
import email
import email.policy
import html
import http.server
import json
import os
import pathlib
import sqlite3
import subprocess
import sys
import tempfile
import threading
import uuid

from shared_dialog_io import wait


NATIVE = r'''#!/usr/bin/python3
import json
import os
import pathlib
import re
import sys
import threading
import time

root = pathlib.Path(__file__).resolve().parent
if sys.argv[1:] == ['login', 'status']:
    print('Logged in using synthetic local auth')
    sys.exit(0)

lock = threading.Lock()
thread = 'fixture-native-history'
turn = None
label = None

def send(message):
    with lock:
        print(json.dumps(message), flush=True)

def done():
    send({'method': 'item/completed', 'params': {'threadId': thread, 'turnId': turn,
          'item': {'type': 'agentMessage', 'id': 'final', 'phase': 'final_answer', 'text': 'final/' + label}}})
    send({'method': 'turn/completed', 'params': {'threadId': thread, 'turn': {'id': turn, 'status': 'completed'}}})

def finish_interrupted():
    while not (root / 'release-revocation').exists():
        time.sleep(.015)
    send({'method': 'item/completed', 'params': {'threadId': thread, 'turnId': turn,
          'item': {'type': 'agentMessage', 'id': 'post-revoke', 'phase': 'final_answer', 'text': 'revoked peer final'}}})
    send({'method': 'turn/completed', 'params': {'threadId': thread, 'turn': {'id': turn, 'status': 'interrupted'}}})

def wait_for_release():
    while not (root / 'release-owner').exists():
        time.sleep(.015)
    send({'id': turn_request, 'result': {'turn': {'id': turn}}})
    done()

for line in sys.stdin:
    request = json.loads(line)
    with (root / 'rpc.log').open('a') as log:
        log.write(json.dumps(request) + '\n')
    method, rid, params = request.get('method'), request.get('id'), request.get('params', {})
    if method == 'thread/read':
        assert params == {'threadId': thread, 'includeTurns': False}
        send({'id': rid, 'result': {'thread': {'id': thread, 'cwd': str(root), 'status': {'type': 'idle'}}}})
    elif method in ('thread/start', 'thread/resume'):
        if method == 'thread/resume':
            assert params['threadId'] == thread
            assert (root / 'provider-history').read_text() == 'the existing native work history'
        send({'id': rid, 'result': {'thread': {'id': thread}}})
    elif method == 'turn/start':
        assert params['threadId'] == thread
        prompt = params['input'][0]['text']
        label = 'peer' if '[BRAZIKAI_MATERIAL_V1:' in prompt else prompt
        if label == 'seed':
            (root / 'provider-history').write_text('the existing native work history')
        turn = 'turn-' + label
        if label == 'lost-ack':
            os._exit(0)
        if label == 'owner':
            turn_request = rid
            threading.Thread(target=wait_for_release, daemon=True).start()
            continue
        send({'id': rid, 'result': {'turn': {'id': turn}}})
        if label == 'peer':
            context = params['additionalContext']['telecodex_delivery']['value']
            directory = re.search(r'directory:\n([^\n]+/out)\n', context).group(1)
            (pathlib.Path(directory) / 'peer-output.txt').write_text('peer fixture file\n')
        if label in ('peer', 'peer-revoke', 'peer-unknown', 'source-revoke'):
            send({'id': 'private-question', 'method': 'item/tool/requestUserInput', 'params': {
                'threadId': thread, 'turnId': turn, 'itemId': 'private-item', 'isBlocking': True,
                'questions': [{'id': 'first', 'header': 'Fixture', 'question': 'private question ' + label,
                               'options': [{'label': 'Yes', 'description': 'Confirm the synthetic answer'}]}]}})
        else:
            done()
    elif method == 'turn/interrupt':
        assert params == {'threadId': thread, 'turnId': turn}
        if label == 'peer-unknown':
            os._exit(0)
        assert label == 'peer-revoke'
        send({'id': rid, 'result': {}})
        send({'method': 'turn/completed', 'params': {'threadId': thread,
              'turn': {'id': 'wrong-provider-turn', 'status': 'interrupted'}}})
        threading.Thread(target=finish_interrupted, daemon=True).start()
    elif method is None and rid == 'private-question':
        assert request['result']['answers'] == {'first': {'answers': ['Yes']}}
        send({'method': 'serverRequest/resolved', 'params': {'threadId': thread, 'turnId': turn,
                                                            'requestId': 'private-question'}})
        done()
    elif rid is not None:
        send({'id': rid, 'result': {}})
'''


def run(binary, revoke_mode):
    with tempfile.TemporaryDirectory(prefix='native-shared-private-') as name:
        root = pathlib.Path(name).resolve()
        db_path = root / 'state.sqlite'
        fake = root / 'codex'
        fake.write_text(NATIVE)
        fake.chmod(0o700)
        source_extra = root / 'source-extra'
        source_extra.mkdir()
        pending, sent, responses = [], [], {}
        origins, violations, ownership = {}, [], {}
        lock = threading.Lock()
        lost = set()
        retired = threading.Event()
        worker = {'workerId': 'fixture-worker', 'accountId': 'fixture-codex-account'}

        def query(sql, params=()):
            if not db_path.exists():
                return []
            with sqlite3.connect(db_path, timeout=1) as db:
                try:
                    return db.execute(sql, params).fetchall()
                except sqlite3.OperationalError as error:
                    if 'no such table' not in str(error):
                        raise
                    return []

        class Telegram(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                raw = self.rfile.read(int(self.headers.get('Content-Length', 0)))
                content_type = self.headers.get('Content-Type', '')
                if 'multipart/form-data' in content_type:
                    mime = email.message_from_bytes(f'Content-Type: {content_type}\r\n\r\n'.encode() + raw,
                                                   policy=email.policy.default)
                    payload = {}
                    for part in mime.iter_parts():
                        key = part.get_param('name', header='Content-Disposition')
                        value = part.get_payload(decode=True)
                        if key == 'brazikai_shared_private_output':
                            payload[key] = json.loads(value)
                        elif key in ('chat_id', 'message_thread_id'):
                            payload[key] = int(value)
                        elif part.get_filename():
                            payload[key] = (part.get_filename(), value.decode())
                else:
                    payload = json.loads(raw or b'{}')
                method = self.path.rsplit('/', 1)[-1]
                result, status = True, 200
                if method == 'getMe':
                    result = {'id': 42, 'is_bot': True, 'first_name': 'Fixture', 'username': 'FixtureBot'}
                elif method == 'brazikaiQuestionCapabilities':
                    result = {'protocol': 'brazikai-question', 'schema': 2,
                              'outbound_receipts': True, 'qualified_replies': True}
                elif method == 'getUpdates':
                    with lock:
                        result = pending[:]
                        pending.clear()
                    if not result:
                        threading.Event().wait(.03)
                elif method == 'brazikaiSharedPrivateResult':
                    nonce = payload['requestNonce']
                    if nonce in lost:
                        lost.remove(nonce)
                        status = 503
                    else:
                        if payload.get('kind') == 'revoke' and payload.get('result', {}).get('status') == 'revoked':
                            retired.set()
                        responses[nonce] = payload
                elif method in ('sendMessage', 'sendMessageDraft', 'editMessageText', 'sendChatAction',
                                'sendDocument', 'deleteMessage', 'answerCallbackQuery'):
                    with lock:
                        chat = payload.get('chat_id')
                        topic = payload.get('message_thread_id') or 0
                        proof = payload.get('brazikai_shared_private_output')
                        if retired.is_set() and (chat == 200 or (proof and proof['actorId'] == 200)):
                            violations.append((method, payload))
                        if origins and (proof is not None or chat in (100, 200) or method == 'answerCallbackQuery'):
                            original = origins.get(proof.get('updateSeq')) if proof else None
                            if not proof or proof != original or (chat is not None and chat != proof['actorId']):
                                violations.append((method, payload))
                            elif method in ('deleteMessage', 'editMessageText') and ownership.get(payload['message_id']) != proof:
                                violations.append((method, payload))
                            elif method not in ('deleteMessage', 'editMessageText', 'answerCallbackQuery') and f'{chat}:{topic}' != proof['scope']:
                                violations.append((method, payload))
                        message_id = payload.get('message_id') or len(sent) + 1000
                        if method in ('sendMessage', 'sendDocument'):
                            ownership[message_id] = proof
                        result = ({'message_id': message_id, 'chat': {'id': chat, 'type': 'private'},
                                   'message_thread_id': topic, 'text': payload.get('text')}
                                  if method in ('sendMessage', 'editMessageText', 'sendDocument') else True)
                        sent.append((method, payload, result))
                data = json.dumps({'ok': True, 'result': result} if status == 200 else
                                  {'ok': False, 'description': 'synthetic lost control ACK'}).encode()
                self.send_response(status)
                self.send_header('Content-Length', str(len(data)))
                self.end_headers()
                try:
                    self.wfile.write(data)
                except BrokenPipeError:
                    pass

            def log_message(self, *args):
                pass

        server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Telegram)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        config = root / 'fixture.toml'
        config.write_text(f'''db_path="{db_path}"
startup_admin_ids=[100]
poll_timeout_seconds=1
edit_debounce_ms=25
[telegram]
bot_token="synthetic"
api_base="http://127.0.0.1:{server.server_port}"
trusted_broker=true
questions_v2=true
prepared_material_steer_v1=true
activity_indicator=true
show_unfinished_messages=false
[telegram.shared_private_identity]
worker_id="{worker['workerId']}"
account_id="{worker['accountId']}"
[codex]
binary="{fake}"
default_cwd="{root}"
default_sandbox="read-only"
default_search_mode="disabled"
auto_attach_latest_history=false
import_cli_history=false
import_desktop_history=false
''')
        env = dict(os.environ, HOME=name, CODEX_HOME=str(root / 'home'), RUST_LOG='warn')
        counter = 0
        process = None

        def start():
            nonlocal process
            process = subprocess.Popen([binary, str(config)], cwd=root, env=env,
                                       stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)

        def stop():
            if process.poll() is None:
                process.terminate()
            try:
                _, error = process.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                _, error = process.communicate(timeout=5)
            if sys.exc_info()[0]:
                print(error[-4000:], file=sys.stderr)

        def submit(body, valid_output=False):
            nonlocal counter
            with lock:
                counter += 1
                body['update_id'] = counter
                if valid_output:
                    origins[counter] = {**body['brazikai_shared_private_input'], 'updateSeq': counter}
                pending.append(body)
            return counter

        def message(text, chat=100, topic=0, actor=None):
            return {'message_id': counter + 1, 'chat': {'id': chat, 'type': 'private'},
                    'message_thread_id': topic, 'from': {'id': chat if actor is None else actor,
                    'is_bot': False, 'first_name': 'Synthetic'}, 'text': text}

        def complete(update, status='handled'):
            wait(lambda: query('SELECT status FROM incoming_updates WHERE update_id=?', (update,)) == [(status,)],
                 lambda: query('SELECT update_id,status,turn_id FROM incoming_updates'))

        def control(kind, options=None, nonce=None, lose_ack=False):
            nonce = nonce or str(uuid.uuid4())
            body = {'version': 1, 'requestNonce': nonce, 'ownerId': 100, 'linkId': link,
                    'kind': kind, **worker, **(options or {})}
            if lose_ack:
                lost.add(nonce)
            responses.pop(nonce, None)
            seq = submit({'brazikai_shared_private_control': body})
            if lose_ack:
                complete(seq, 'undetermined')
                return None
            return wait(lambda: responses.get(nonce))

        def requests(method):
            path = root / 'rpc.log'
            if not path.exists():
                return []
            return [row for line in path.read_text().splitlines()
                    if (row := json.loads(line)).get('method') == method]

        def starts():
            return requests('turn/start')

        link = str(uuid.uuid4())
        try:
            start()
            complete(submit({'message': message('seed')}), 'settled')
            sid, epoch, thread = query('SELECT id,manual_generation,codex_thread_id FROM sessions')[0]
            assert thread == 'fixture-native-history'
            # Emulate an existing working conversation with settings different from installation defaults.
            with sqlite3.connect(db_path) as db:
                db.execute("""UPDATE sessions SET model='source-model', reasoning_effort='high',
                    sandbox_mode='workspace-write', approval_policy='on-request', search_mode='cached',
                    session_prompt='Source workspace instructions', service_tier='fast', add_dirs_json=?
                    WHERE id=?""", (json.dumps([str(source_extra)]), sid))
            before_link = {'sourceScope': '100:0', 'targetScope': '200:7', 'targetActorId': 200,
                           'expectedSessionId': sid, 'expectedBindingEpoch': epoch, 'expectedThreadId': thread}
            assert control('link', {**before_link, 'expectedBindingEpoch': epoch + 1})['error']['code']
            nonce = str(uuid.uuid4())
            control('link', before_link, nonce=nonce, lose_ack=True)
            receipt = control('status')['result']
            assert receipt['status'] == 'linked'
            assert control('link', before_link, nonce=nonce)['result'] == receipt
            assert 'error' in control('revoke', nonce=nonce)
            assert 'error' in control('link', {**before_link, 'targetScope': '200:9'})
            assert query('SELECT tg_user_id,allowed FROM users') == [(100, 1)]
            assert query('SELECT chat_id,thread_id,creator_user_id,codex_thread_id FROM sessions ORDER BY id') == [
                (100, 0, 100, thread), (200, 7, 200, thread)]

            def proof(side):
                return {'version': 1, 'linkId': link, **worker, 'threadId': thread,
                        'actorId': 100 if side == 'source' else 200,
                        'scope': receipt[f'{side}Scope'], 'sessionId': receipt[f'{side}SessionId'],
                        'bindingEpoch': receipt[f'{side}BindingEpoch']}

            def typed(text, side, valid_output=False, **override):
                envelope = proof(side)
                chat, topic = map(int, envelope['scope'].split(':'))
                if 'address' in override:
                    chat, topic, actor = override.pop('address')
                else:
                    actor = chat
                return submit({'message': message(text, chat, topic, actor),
                               'brazikai_shared_private_input': {**envelope, **override}}, valid_output)

            for invalid in [typed('wrong actor', 'target', address=(200, 7, 900)),
                            typed('wrong topic', 'target', address=(200, 8, 200)),
                            typed('wrong account', 'target', accountId='unrelated'),
                            typed('wrong epoch', 'target', bindingEpoch=999),
                            typed('/pwd', 'target'), submit({'message': message('raw target', 200, 7)})]:
                complete(invalid)
            assert len(starts()) == 1
            owner = typed('owner', 'source', True)
            wait(lambda: len(starts()) == 2)
            complete(typed('contending peer', 'target'))
            complete(typed('contending owner', 'source'))
            assert len(starts()) == 2
            (root / 'release-owner').touch()
            complete(owner, 'settled')
            material = str(uuid.uuid4())
            anchor = message('Материалы пользователя\n[BRAZIKAI_MATERIAL_V1:' + material + ']', 200, 7)
            peer = submit({'message': anchor, 'brazikai_shared_private_input': proof('target'),
                           'brazikai_batch': {'version': 1, 'batch_id': material, 'messages': [anchor]}}, True)
            question = wait(lambda: next(((p, r) for method, p, r in sent if 'brazikai_question' in p), None),
                            lambda: (query('SELECT status FROM turns'), starts()[-1]['params']['input']))
            q_payload, q_message = question
            assert q_payload['brazikai_question']['owner_user_id'] == 200
            wait(lambda: query("SELECT delivery FROM question_items_v2") == [('received',)])
            keyboard = q_payload['reply_markup']['inline_keyboard']
            assert all(not button['callback_data'].endswith(':cancel') for row in keyboard for button in row)
            data = keyboard[0][0]['callback_data']
            bad_callback = {'id': 'wrong-question', 'data': data, 'message': q_message,
                            'from': message('', 200, 7, 900)['from']}
            complete(submit({'callback_query': bad_callback, 'brazikai_shared_private_input': proof('target')}))
            assert not [p for method, p, _ in sent if method == 'answerCallbackQuery']
            callback = {**bad_callback, 'id': 'peer-question', 'from': message('', 200, 7)['from']}
            forged_cancel = {**callback, 'id': 'forged-cancel', 'data': data.rsplit(':', 1)[0] + ':cancel'}
            complete(submit({'callback_query': forged_cancel, 'brazikai_shared_private_input': proof('target')}))
            assert not [p for method, p, _ in sent if method == 'answerCallbackQuery']
            assert query('SELECT status FROM turns ORDER BY id DESC LIMIT 1') == [('running',)]
            answer = submit({'callback_query': callback, 'brazikai_shared_private_input': proof('target')}, True)
            complete(peer, 'settled')
            wait(lambda: query('SELECT state FROM shared_dialog_claims WHERE update_id=?', (peer,)) == [('settled',)],
                 lambda: query('SELECT manifest,retention_state,delivery_state,execution_diagnostic FROM produced_outputs'))
            wait(lambda: any(p.get('callback_query_id') == 'peer-question' and p['brazikai_shared_private_output']['updateSeq'] == answer
                             for method, p, _ in sent if method == 'answerCallbackQuery'))
            uploads = [p for method, p, _ in sent if method == 'sendDocument']
            assert any(p.get('document') == ('peer-output.txt', 'peer fixture file\n') for p in uploads), (uploads, query('SELECT manifest,retention_state,delivery_state,execution_diagnostic FROM produced_outputs'), [(m, p.get('action')) for m, p, _ in sent])
            for label, chat in [('owner', 100), ('peer', 200)]:
                matched = [p for _, p, _ in sent if 'final/' + label in html.unescape(p.get('text') or '')]
                assert matched and all(p['chat_id'] == chat for p in matched), matched
            assert not violations, violations

            seeded, source_start, peer_start = [r['params'] for r in starts()]
            assert seeded['sandboxPolicy']['type'] == 'readOnly' and seeded['approvalPolicy'] == 'never'
            want_profile = {
                'cwd': str(root), 'model': 'source-model', 'effort': 'high', 'approvalPolicy': 'on-request',
                'config': {'web_search': 'cached'}, 'serviceTier': 'fast',
                'sandboxPolicy': {'type': 'workspaceWrite', 'writableRoots': [str(root), str(source_extra)],
                                  'networkAccess': True, 'excludeTmpdirEnvVar': False, 'excludeSlashTmp': False},
            }
            for params in (source_start, peer_start):
                assert {field: params[field] for field in want_profile} == want_profile
            source_resume, peer_resume = [r['params'] for r in requests('thread/resume')]
            assert source_resume == peer_resume
            assert source_resume['sandbox'] == 'workspace-write' and source_resume['approvalPolicy'] == 'on-request'
            assert 'Source workspace instructions' in source_resume['developerInstructions']
            assert query("SELECT t.session_id,t.from_user_id FROM incoming_updates u JOIN turns t ON t.id=u.turn_id WHERE u.update_id IN (?,?) ORDER BY u.update_id", (owner, peer)) == [
                (receipt['sourceSessionId'], 100), (receipt['targetSessionId'], 200)]

            stop()
            start()
            assert control('status')['result'] == receipt
            side = 'source' if revoke_mode == 'source' else 'target'
            label = 'source-revoke' if revoke_mode == 'source' else ('peer-unknown' if revoke_mode == 'unknown' else 'peer-revoke')
            last_turn = typed(label, side, True)
            q_payload, q_message = wait(lambda: next(((p, r) for _, p, r in sent
                if p.get('brazikai_question') and 'private question ' + label in p.get('text', '')), None))
            wait(lambda: query("SELECT delivery FROM question_items_v2 ORDER BY rowid DESC LIMIT 1") == [('received',)])
            option = q_payload['reply_markup']['inline_keyboard'][0][0]['callback_data']
            def answer_for(actor, callback_id):
                return {'callback_query': {'id': callback_id, 'data': option, 'message': q_message,
                             'from': message('', actor)['from']}, 'brazikai_shared_private_input': proof(side)}

            revoked = control('revoke')['result']
            assert revoked == {**receipt, 'status': 'revoked'}
            assert control('link', before_link)['result'] == revoked
            assert control('revoke')['result'] == revoked
            complete(typed('revoked peer', 'target'))
            if revoke_mode == 'source':
                assert not requests('turn/interrupt')
                assert query('SELECT revoked FROM question_sets_v2 ORDER BY rowid DESC LIMIT 1') == [(0,)]
                submit(answer_for(100, 'source-answer-after-revoke'), True)
                complete(last_turn, 'settled')
            else:
                interrupts = wait(lambda: requests('turn/interrupt'))
                assert [r['params'] for r in interrupts] == [{'threadId': thread, 'turnId': 'turn-' + label}]
                assert query('SELECT revoked FROM question_sets_v2 ORDER BY rowid DESC LIMIT 1') == [(1,)]
                # Race a valid same-actor response against cancellation while
                # the provider has received the interrupt but has no terminal fact.
                late = submit(answer_for(200, 'peer-answer-during-revoke'))
                complete(late)
                assert not any(p.get('callback_query_id') == 'peer-answer-during-revoke' for _, p, _ in sent)
                assert not query('SELECT 1 FROM question_answer_receipts_v2 WHERE update_id=?', (late,))
                complete(typed('owner before terminal', 'source'))
                assert len(starts()) == 4
                if revoke_mode == 'unknown':
                    complete(last_turn, 'undetermined')
                    wait(lambda: query('SELECT lane_state FROM shared_dialog_links') == [('unknown',)])
                    stop()
                    start()
                    assert control('revoke')['result'] == revoked
                    complete(typed('owner held after restart', 'source'))
                    assert len(starts()) == 4 and len(requests('turn/interrupt')) == 1
                    assert not violations, violations
                    print('shared-private native IO PASS (lost interrupt ACK, durable revoke, UNKNOWN after restart)')
                    return
                assert query('SELECT lane_state FROM shared_dialog_links') == [('busy',)]
                assert query('SELECT terminal_status FROM owner_stop_intents') == [(None,)]
                (root / 'release-revocation').touch()
                complete(last_turn, 'settled')
                assert query('SELECT terminal_status FROM owner_stop_intents') == [('cancelled',)]
                assert len(requests('turn/interrupt')) == 1
                assert not any('revoked peer final' in (p.get('text') or '') for _, p, _ in sent)
            wait(lambda: query('SELECT lane_state FROM shared_dialog_links') == [('idle',)])
            complete(typed('owner after revoke', 'source', True), 'settled')
            complete(typed('lost-ack', 'source', True), 'undetermined')
            wait(lambda: query('SELECT lane_state FROM shared_dialog_links') == [('unknown',)])
            stop()
            start()
            assert control('status')['result'] == revoked
            complete(typed('owner held after restart', 'source'))
            assert not violations, violations
            assert len(starts()) == 6
            assert all(r['params']['threadId'] == thread for r in starts())
            print('shared-private native IO PASS (profile parity, Q2, file, revoke ' + revoke_mode + ', UNKNOWN, restart)')
        finally:
            if process:
                stop()
            server.shutdown()
            server.server_close()


if __name__ == '__main__':
    for mode in sys.argv[2:] or ['peer', 'source', 'unknown']:
        run(str(pathlib.Path(sys.argv[1]).resolve()), mode)
