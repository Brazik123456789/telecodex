#!/usr/bin/env python3
"""Real native HTTP/SQLite journeys with a synthetic App Server; no live services."""
import html
import hashlib
import copy
import http.server
import json
import os
import pathlib
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import uuid


def wait(predicate, detail=lambda: '', seconds=12):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        value = predicate()
        if value:
            return value
        threading.Event().wait(.02)
    raise AssertionError('shared-dialog fixture timeout: ' + str(detail()))


def main(binary, dialog_controls=False, exclusive_transfer=False, review_settings_guard=False, review_settings_prelink=False, used_group_new_link=False, legacy_new_binary=None):
    with tempfile.TemporaryDirectory(prefix='native-shared-dialog-') as name:
        root = pathlib.Path(name)
        dbpath = root / 'state.sqlite'
        updates, calls, controls = [], [], {}
        lock = threading.Lock()
        final_waiting, final_release = threading.Event(), threading.Event()
        final_release.set()
        fake = root / 'codex'
        fake.write_text('''#!/usr/bin/python3
import json,sys,os,time,threading
from pathlib import Path
root=Path(__file__).parent
if sys.argv[1:]==['login','status']:
 print('Logged in using synthetic local auth');sys.exit(0)
output=threading.Lock()
def send(v):
 with output: print(json.dumps(v),flush=True)
def done(thread,turn,label):
 while not (root/('finish-'+label)).exists():time.sleep(.02)
 send({'method':'item/started','params':{'threadId':thread,'turnId':turn,'item':{'type':'agentMessage','id':'answer','phase':'final_answer'}}})
 send({'method':'item/agentMessage/delta','params':{'threadId':thread,'turnId':turn,'itemId':'answer','delta':'final/'+label}})
 send({'method':'item/completed','params':{'threadId':thread,'turnId':turn,'item':{'type':'agentMessage','phase':'final_answer','id':'answer','text':'final/'+label}}})
 send({'method':'turn/completed','params':{'threadId':thread,'turn':{'id':turn,'status':'completed'}}})
thread='native-group-old' if (root/'old-group-mode').exists() else 'native-shared-exact';turn=''
for line in sys.stdin:
 r=json.loads(line);method=r.get('method');rid=r.get('id');p=r.get('params',{})
 with open(root/'rpc.log','a') as f:f.write(json.dumps(r)+'\\n')
 if rid is None:continue
 result={}
 if method in ('thread/start','thread/resume'):result={'thread':{'id':thread}}
 if method=='model/list':result={'data':[{'id':'synthetic-model','isDefault':True},{'id':'alternate-model'}]}
 if method=='account/rateLimits/read':result={'rateLimits':{'primary':{'usedPercent':12,'windowDurationMins':300,'resetsAt':1900000000},'credits':{'private':'secret'},'planType':'private-plan'}}
 if method=='turn/start':
  text=p['input'][0]['text'];label=next((x for x in ['initial','private-active','group-active','private-again'] if x in text),'group-active')
  turn='turn-'+label
  (root/('seen-'+label)).touch()
  while not (root/('ack-'+label)).exists():time.sleep(.02)
  result={'turn':{'id':turn,'status':'inProgress'}}
 if method=='turn/steer':result={'turnId':turn}
 send({'id':rid,'result':result})
 if method=='turn/start':threading.Thread(target=done,args=(thread,turn,label),daemon=True).start()
''')
        fake.chmod(0o700)

        class Telegram(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                payload = json.loads(self.rfile.read(int(self.headers.get('Content-Length', '0'))) or b'{}')
                method = self.path.rsplit('/', 1)[-1]
                with lock:
                    calls.append((method, payload))
                result = True
                if method == 'getMe':
                    result = {'id': 123, 'is_bot': True, 'first_name': 'Fixture',
                              'username': 'FixtureBot', 'has_topics_enabled': True}
                elif method == 'getUpdates':
                    with lock:
                        result = updates[:]
                        updates.clear()
                    if not result:
                        threading.Event().wait(.04)
                elif method in ('brazikaiGroupResult', 'brazikaiDialogResult'):
                    with lock:
                        controls[payload['requestNonce']] = payload
                elif method in ('sendMessage', 'editMessageText'):
                    if 'final/private-active' in html.unescape(payload.get('text', '')):
                        final_waiting.set()
                        assert final_release.wait(12), 'terminal publication gate expired'
                    result = {'message_id': len(calls) + 100,
                              'chat': {'id': payload['chat_id'], 'type': 'private' if payload['chat_id'] > 0 else 'supergroup'},
                              'message_thread_id': payload.get('message_thread_id', 0), 'text': payload['text']}
                data = json.dumps({'ok': True, 'result': result}).encode()
                self.send_response(200)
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
        token = root / 'token'
        token.write_text('synthetic-secret')
        token.chmod(0o600)
        cfg = root / 'fixture.toml'
        cfg.write_text(f'''db_path="{dbpath}"
startup_admin_ids=[100]
poll_timeout_seconds=1
edit_debounce_ms=25
[telegram]
bot_token_file="{token}"
api_base="http://127.0.0.1:{server.server_port}"
trusted_broker=true
prepared_material_steer_v1=true
group_material_v1=true
group_control_v1=true
dialog_control_v1={str(dialog_controls).lower()}
show_unfinished_messages=false
[codex]
binary="{fake}"
default_cwd="{root}"
auto_attach_latest_history=false
import_cli_history=false
import_desktop_history=false
''')
        env = dict(os.environ, HOME=name, CODEX_HOME=str(root / 'home'), RUST_LOG='warn')
        process = subprocess.Popen([legacy_new_binary or binary, str(cfg)], cwd=root, env=env,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        counter = 0

        def query(sql, params=()):
            if not dbpath.exists():
                return []
            with sqlite3.connect(dbpath, timeout=1) as db:
                try:
                    return db.execute(sql, params).fetchall()
                except sqlite3.OperationalError as error:
                    if 'no such table' not in str(error):
                        raise
                    return []

        def rpc():
            path = root / 'rpc.log'
            return [json.loads(row) for row in path.read_text().splitlines()] if path.exists() else []

        def submit(update):
            nonlocal counter
            counter += 1
            update['update_id'] = counter
            with lock:
                updates.append(update)
            return counter

        def message(text, chat=100, topic=0, author=100):
            return {'message_id': counter + 1, 'chat': {'id': chat, 'type': 'private' if chat > 0 else 'supergroup'},
                    'message_thread_id': topic, 'from': {'id': author, 'is_bot': False, 'first_name': 'Synthetic'}, 'text': text}

        def control(kind, params):
            nonce = str(uuid.uuid4())
            submit({'brazikai_group_control': {'version': 1, 'requestNonce': nonce,
                    'ownerId': 100, 'kind': kind, 'params': params}})
            return wait(lambda: controls.get(nonce), lambda: query('SELECT update_id,status FROM incoming_updates'))

        def dialog(kind, scope='-100:7', actor=200, params=None, envelope=None):
            chat, topic = map(int, scope.split(':'))
            row = query("SELECT s.id,s.manual_generation,COALESCE(g.binding_epoch,0),s.codex_thread_id,s.cwd FROM sessions s LEFT JOIN group_bindings g ON g.session_id=s.id WHERE s.chat_id=? AND s.thread_id=?", (chat,topic))[0]
            now = int(time.time()*1000)
            request = envelope or {'version':1, 'requestNonce':str(uuid.uuid4()), 'ownerId':100, 'actorId':actor, 'scope':scope,
                'sessionId':row[0], 'bindingEpoch':row[1], 'groupEpoch':row[2], 'threadId':row[3], 'cwd':row[4],
                'source':{'realUpdateId':counter+1000, 'sourceReceipt':str(uuid.uuid4()), 'membershipRevision':1, 'receivedAt':now, 'expiresAt':now+60000},
                'kind':kind, 'params':params or {}}
            submit({'brazikai_dialog_control':request})
            response = wait(lambda: controls.get(request['requestNonce']), lambda: query('SELECT update_id,status FROM incoming_updates'))
            return response, request

        def status(id, value):
            return query('SELECT status FROM incoming_updates WHERE update_id=?', (id,)) == [(value,)]

        def group_input(label, epoch):
            receipt = str(uuid.uuid4())
            anchor = message('Материалы пользователя\n[BRAZIKAI_MATERIAL_V1:' + receipt + ']', -100, 7, 200)
            return {'message': anchor, 'brazikai_batch': {'version': 1, 'batch_id': receipt, 'messages': [anchor]},
                    'brazikai_group_input': {'version': 1, 'grantId': str(uuid.uuid4()), 'ownerId': 100, 'authorId': 200,
                     'scope': '-100:7', 'bindingEpoch': epoch, 'policyVersion': 1, 'materialReceipt': receipt}}, label

        def review(settings):
            receipt = str(uuid.uuid4())
            guard = {key: owner['result'][key] for key in ['version','ownerId','scope','sessionId','threadId','bindingEpoch','settingsId']}
            guard.update(materialReceipt=receipt, expectedEffectiveDigest=settings['digest'])
            anchor = message('Материалы пользователя\n[BRAZIKAI_MATERIAL_V1:' + receipt + ']')
            return {'message':anchor,'brazikai_batch':{'version':1,'batch_id':'human-review:'+str(counter+1000),'messages':[anchor],'review_settings_guard':guard}}

        def no_start(rid, envelope):
            wait(lambda:status(rid,'handled'),lambda:query('SELECT update_id,status FROM incoming_updates'))
            row = query('SELECT receipt_json FROM review_settings_rejections WHERE update_id=?',(rid,))
            proof = json.loads(row[0][0])
            guard = envelope['brazikai_batch']['review_settings_guard']
            guard_digest = hashlib.sha256(json.dumps(guard,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).hexdigest()
            assert proof == {'version':1,'kind':'RejectedBeforeStart','updateId':rid,'materialReceipt':guard['materialReceipt'],
                'guardDigest':guard_digest,'expectedEffectiveDigest':guard['expectedEffectiveDigest'],
                'observedEffectiveDigest':proof['observedEffectiveDigest'],'ownerId':100,'sessionId':guard['sessionId'],
                'scope':'100:0','threadId':guard['threadId'],'bindingEpoch':guard['bindingEpoch'],'settingsId':guard['settingsId'],
                'reason':'SETTINGS_CHANGED','localTurnId':None}
            assert proof['expectedEffectiveDigest'] != proof['observedEffectiveDigest']
            assert query('SELECT turn_id FROM incoming_updates WHERE update_id=?',(rid,)) == [(None,)]
            assert not query('SELECT update_id FROM shared_dialog_claims WHERE update_id=?',(rid,))
            assert not query("SELECT update_id FROM incoming_updates WHERE status='undetermined'")
            return proof


        try:
            # Opted-in controls can configure an empty session without sharing null threads.
            if dialog_controls:
                created = submit({'message':message('/pwd')})
                wait(lambda: status(created,'handled'))
                first_settings, _ = dialog('readSettings','100:0',100)
                assert first_settings['result']['threadId'] is None
                initial_model, _ = dialog('setModel','100:0',100,{'expectedRevision':0,'value':'synthetic-model'})
                initial_effort, _ = dialog('setEffort','100:0',100,{'expectedRevision':1,'value':'low'})
                initial_settings_id = initial_effort['result']['settingsId']
                models, original = dialog('readModels','100:0',100)
                before = len(rpc())
                replay, _ = dialog('readModels','100:0',100,envelope=original)
                assert replay == models and len(rpc()) == before, 'full read result replay started RPC'
                limits, _ = dialog('readLimits','100:0',100)
                assert limits['result']['limits']['primary']['usedPercent'] == 12
                assert 'private-plan' not in json.dumps(limits) and 'secret' not in json.dumps(limits)
                assert not [r for r in rpc() if r.get('method') in ('thread/start','thread/resume','turn/start')]
            # Establish the existing native history through the real private ingress.
            (root / 'ack-initial').touch()
            (root / 'finish-initial').touch()
            first = submit({'message': message('initial')})
            wait(lambda: status(first, 'settled'), lambda: (query('SELECT * FROM incoming_updates'), rpc()))
            source = control('session', {'scope': '100:0'})['result']
            target = control('bindGroup', {'scope': '-100:7'})['result']
            if used_group_new_link:
                # Run the existing immutable pre-upgrade binary through real New first.
                # No SQL writes/deletes manufacture proof or remove old history.
                (root/'old-group-mode').touch()
                (root/'ack-group-active').touch(); (root/'finish-group-active').touch()
                for _ in range(2):
                    group,_=group_input('old-group-used',target['groupEpoch'])
                    rid=submit(group)
                    wait(lambda:status(rid,'settled'),lambda:(query('SELECT update_id,status FROM incoming_updates'),rpc()))
                (root/'old-group-mode').unlink()
                old_target=control('session',{'scope':'-100:7'})['result']
                assert old_target['threadId']=='native-group-old'
                history=query('SELECT * FROM turns WHERE session_id=? ORDER BY id',(target['sessionId'],))
                snapshots=query('SELECT * FROM turn_settings WHERE turn_id IN (SELECT id FROM turns WHERE session_id=?) ORDER BY turn_id',(target['sessionId'],))
                fresh=control('newGroup',{'scope':'-100:7'})['result']
                assert fresh['sessionId']==target['sessionId'] and fresh['threadId'] is None
                assert fresh['bindingEpoch']==old_target['bindingEpoch']+1 and fresh['groupEpoch']==old_target['groupEpoch']+1
                assert query('SELECT force_fresh_thread FROM sessions WHERE id=?',(target['sessionId'],))==[(1,)]
                params={'linkId':str(uuid.uuid4()),'sourceScope':'100:0','targetScope':'-100:7','expectedSessionId':source['sessionId'],'expectedBindingEpoch':source['bindingEpoch'],
                    'expectedTargetSessionId':fresh['sessionId'],'expectedTargetBindingEpoch':fresh['bindingEpoch'],'expectedGroupEpoch':fresh['groupEpoch'],'expectedThreadId':source['threadId'],'expectedCwd':source['cwd']}
                if legacy_new_binary:
                    assert not query("SELECT name FROM sqlite_master WHERE name='group_new_generations'")
                    assert 'error' in control('linkShared',params), 'old native must retain the diagnostic used-target refusal'
                    wait(lambda:status(counter,'handled'))
                    assert query('SELECT * FROM turns WHERE session_id=? ORDER BY id',(target['sessionId'],))==history
                    process.terminate(); _,error=process.communicate(timeout=5)
                    process=subprocess.Popen([binary,str(cfg)],cwd=root,env=env,stdout=subprocess.DEVNULL,stderr=subprocess.PIPE,text=True)
                    wait(lambda:query("SELECT name FROM sqlite_master WHERE name='group_new_generations'"))
                    assert query('SELECT count(*) FROM group_new_generations')==[(0,)]
                receipt=control('linkShared',params)['result']
                assert receipt['status']=='linked' and receipt['threadId']==source['threadId']
                assert query('SELECT * FROM turns WHERE session_id=? ORDER BY id',(target['sessionId'],))==history
                assert query('SELECT * FROM turn_settings WHERE turn_id IN (SELECT id FROM turns WHERE session_id=?) ORDER BY turn_id',(target['sessionId'],))==snapshots
                owner,_=dialog('readSettings','100:0',100); member,_=dialog('readSettings')
                for field in ['settingsId','revision','model','effort','digest']:
                    assert owner['result'][field]==member['result'][field],field
                assert member['result']['model']=='synthetic-model' and member['result']['effort']=='low'
                group,_=group_input('new-shared-group',receipt['groupEpoch'])
                rid=submit(group);wait(lambda:status(rid,'settled'),lambda:(query('SELECT update_id,status FROM incoming_updates'),rpc()))
                starts=[r for r in rpc() if r.get('method')=='turn/start']
                assert len(starts)==4 and starts[-1]['params']['threadId']==source['threadId']
                assert starts[-1]['params']['model']=='synthetic-model' and starts[-1]['params']['effort']=='low'
                sent=[p for method,p in calls if method in ('sendMessage','editMessageText') and 'final/group-active' in html.unescape(p.get('text',''))]
                assert sent and all(p['chat_id']==-100 and p.get('message_thread_id',0)==7 for p in sent)
                assert query('SELECT count(*) FROM turns WHERE session_id=?',(target['sessionId'],))==[(3,)]
                assert query('SELECT count(*) FROM turns WHERE session_id=? AND id<=?',(target['sessionId'],history[-1][0]))==[(2,)]
                assert not query("SELECT update_id FROM incoming_updates WHERE status='undetermined'")
                print(json.dumps({'scenario':'used_group_new_shared_link','legacy_upgrade':bool(legacy_new_binary),'old_turns_preserved':len(history),'same_source_thread_and_settings':True,'old_native_refusal_retained':bool(legacy_new_binary),'real_native_new_turns':4}),flush=True)
                return
            if exclusive_transfer:
                before, old_source = dialog('readSettings','100:0',100)
                dialog('setModel',params={'expectedRevision':0,'value':'alternate-model'})
                stale_target, old_target = dialog('readSettings')
                params={'transferId':str(uuid.uuid4()),'sourceScope':'100:0','targetScope':'-100:7','expectedSessionId':source['sessionId'],'expectedBindingEpoch':source['bindingEpoch']}
                moved=control('transfer',params)['result']
                assert moved['status']=='moved' and moved['sessionId']==source['sessionId']
                after,_=dialog('readSettings')
                for field in ['settingsId','revision','model','effort','digest','threadId','cwd','ownerId','sessionId']:
                    assert after['result'][field]==before['result'][field],(field,before,after)
                assert after['result']['scope']=='-100:7' and after['result']['bindingEpoch']==source['bindingEpoch']+1
                assert query('SELECT count(*) FROM dialog_settings_members WHERE session_id=?',(target['sessionId'],))==[(0,)]
                assert query('SELECT binding_epoch,settings_id FROM dialog_settings_members WHERE session_id=?',(source['sessionId'],))==[(after['result']['bindingEpoch'],before['result']['settingsId'])]
                for prior in [old_source,old_target]:
                    prior['requestNonce']=str(uuid.uuid4()); prior['source']['sourceReceipt']=str(uuid.uuid4()); prior['kind']='setEffort'; prior['params']={'expectedRevision':2,'value':'high'}
                    denied,_=dialog('setEffort',envelope=prior); assert 'error' in denied
                (root / 'ack-group-active').touch(); (root / 'finish-group-active').touch()
                group,_=group_input('group-active',after['result']['groupEpoch'])
                gid=submit(group)
                wait(lambda:status(gid,'settled'),lambda:(query('SELECT update_id,status FROM incoming_updates'),rpc()))
                starts=[r for r in rpc() if r.get('method')=='turn/start']
                assert len(starts)==2 and all(r['params']['model']=='synthetic-model' and r['params']['effort']=='low' for r in starts)
                snapshot=json.loads(query('SELECT snapshot_json FROM turn_settings ORDER BY turn_id DESC LIMIT 1')[0][0])
                assert snapshot['scope']=='-100:7' and snapshot['revision']==2 and snapshot['settingsId']==before['result']['settingsId']
                changed,_=dialog('setEffort',params={'expectedRevision':2,'value':None})
                assert control('transfer',params)['result']==moved
                reread,_=dialog('readSettings')
                assert reread['result']==changed['result'] and reread['result']['revision']==3
                assert query('SELECT model,reasoning_effort FROM sessions')==[(None,None)]
                assert query("SELECT count(*) FROM turns WHERE status!='completed'")==[(0,)]
                assert not query("SELECT update_id FROM incoming_updates WHERE status='undetermined'")
                print(json.dumps({'scenario':'exclusive_transfer_settings_io','same_session_thread_settings_revision':True,'stale_destination_removed':True,'late_controls_denied':True,'next_turn_preserved_settings':True,'idempotent_retry_preserves_later_setting':True,'provider_turns':2}),flush=True)
                return
            if review_settings_prelink:
                # No safety refusal/UNKNOWN is fabricated or retired in this baseline.
                owner,_=dialog('readSettings','100:0',100)
                stale=review(owner['result'])
                changed,_=dialog('setEffort','100:0',100,{'expectedRevision':2,'value':'medium'})
                early=submit(stale); no_start(early,stale)
                assert query('SELECT count(*) FROM turns') == query('SELECT count(*) FROM turn_settings') == [(1,)]
                assert len([r for r in rpc() if r.get('method')=='turn/start']) == 1
                (root/'ack-group-active').touch();(root/'finish-group-active').touch()
                matching=submit(review(changed['result']))
                wait(lambda:status(matching,'settled'))
                (root/'ack-private-again').touch();(root/'finish-private-again').touch()
                task=submit({'message':message('private-again')})
                wait(lambda:status(task,'settled'))
                assert query('SELECT count(*) FROM turns') == query('SELECT count(*) FROM turn_settings') == [(3,)]
                assert query('SELECT codex_thread_id FROM sessions WHERE id=?',(target['sessionId'],)) == [(None,)]
                assert not query('SELECT id FROM turns WHERE session_id=?',(target['sessionId'],))
                assert not query("SELECT update_id FROM incoming_updates WHERE status IN ('received','processing','queued','steering','answering','started','undetermined','question_saved')")
                assert not query('SELECT update_id FROM shared_dialog_claims')
            link_id = str(uuid.uuid4())
            params = {'linkId': link_id, 'sourceScope': '100:0', 'targetScope': '-100:7',
                      'expectedSessionId': source['sessionId'], 'expectedBindingEpoch': source['bindingEpoch'],
                      'expectedTargetSessionId': target['sessionId'], 'expectedTargetBindingEpoch': target['bindingEpoch'],
                      'expectedGroupEpoch': target['groupEpoch'], 'expectedThreadId': source['threadId'], 'expectedCwd': source['cwd']}
            receipt = control('linkShared', params)['result']
            assert receipt['status'] == 'linked', receipt
            assert control('linkShared', params)['result'] == receipt
            assert control('sharedStatus', {'linkId': link_id})['result'] == receipt
            epoch = receipt['groupEpoch']
            if review_settings_prelink:
                # This is the first actual link, not an idempotent idle/status lookup.
                assert receipt['sourceSessionId']==source['sessionId'] and receipt['targetSessionId']==target['sessionId']
                assert query('SELECT source_session_id,target_session_id,thread_id,lane_state FROM shared_dialog_links') == [(source['sessionId'],target['sessionId'],source['threadId'],'idle')]
                assert query('SELECT codex_thread_id FROM sessions ORDER BY id') == [(source['threadId'],),(source['threadId'],)]
                linked_owner,_=dialog('readSettings','100:0',100)
                linked_member,_=dialog('readSettings')
                for field in ['settingsId','revision','digest','threadId','cwd','ownerId','model','effort']:
                    assert linked_owner['result'][field]==linked_member['result'][field]==changed['result'][field]
                assert not query("SELECT update_id FROM incoming_updates WHERE status='undetermined'")
                assert not query("SELECT update_id FROM shared_dialog_claims WHERE state!='settled'")
                assert len([r for r in rpc() if r.get('method')=='turn/start']) == 3
                print(json.dumps({'scenario':'review_settings_guard_clean_prelink_io','typed_receipts':1,'new_unknown':0,
                    'fresh_review_and_task_completed':True,'empty_target_first_linkShared':'linked',
                    'same_source_thread_and_settings':True,'provider_turns':3}),flush=True)
                return
            if dialog_controls:
                owner, _ = dialog('readSettings','100:0',100)
                member, _ = dialog('readSettings')
                assert owner['result']['settingsId'] == member['result']['settingsId'] == initial_settings_id
                assert member['result']['revision'] == 2 and owner['result']['digest'] == member['result']['digest']
                assert query('SELECT model,reasoning_effort FROM sessions ORDER BY id') == [(None,None),(None,None)]
            if review_settings_guard:
                starts_before = len([r for r in rpc() if r.get('method')=='turn/start'])
                stale = review(owner['result'])
                changed,_=dialog('setEffort',params={'expectedRevision':2,'value':'medium'})
                early = submit(stale)
                no_start(early,stale)
                assert len([r for r in rpc() if r.get('method')=='turn/start']) == starts_before
                assert query('SELECT count(*) FROM turns') == query('SELECT count(*) FROM turn_settings') == [(1,)]
                # Malformed/wrong source or tuple is held, never converted into a drift proof.
                fresh = review(changed['result'])
                for field,value in [('scope','100:7'),('ownerId',101),('bindingEpoch',999),('sessionId',999),('settingsId','b'*64),('materialReceipt',str(uuid.uuid4()))]:
                    bad=copy.deepcopy(fresh);bad['brazikai_batch']['review_settings_guard'][field]=value
                    bad_id=submit(bad);wait(lambda:status(bad_id,'handled'))
                    assert not query('SELECT update_id FROM review_settings_rejections WHERE update_id=?',(bad_id,))
                # Queue a guarded review behind a live turn. Guarded material must not steer.
                active=submit({'message':message('private-active')})
                wait(lambda:(root/'seen-private-active').exists())
                queued=review(changed['result']); late=submit(queued)
                wait(lambda:status(late,'queued'))
                assert query("SELECT count(*) FROM shared_dialog_claims WHERE update_id=? AND state='active'",(late,)) == [(1,)]
                assert not [r for r in rpc() if r.get('method')=='turn/steer']
                changed,_=dialog('setEffort',params={'expectedRevision':3,'value':'high'})
                (root/'ack-private-active').touch();(root/'finish-private-active').touch()
                wait(lambda:status(active,'settled'))
                no_start(late,queued)
                assert len([r for r in rpc() if r.get('method')=='turn/start']) == starts_before+1
                assert query('SELECT count(*) FROM turns') == query('SELECT count(*) FROM turn_settings') == [(2,)]
                wait(lambda:query('SELECT lane_state FROM shared_dialog_links') == [('idle',)])
                # Matching fresh review starts exactly once and stays frozen after mutation.
                matching=review(changed['result']); accepted=submit(matching)
                wait(lambda:(root/'seen-group-active').exists())
                before=query('SELECT snapshot_json FROM turn_settings ORDER BY turn_id DESC LIMIT 1')[0][0]
                assert json.loads(before)['digest']==changed['result']['digest']
                changed,_=dialog('setEffort',params={'expectedRevision':4,'value':'low'})
                assert query('SELECT snapshot_json FROM turn_settings ORDER BY turn_id DESC LIMIT 1') == [(before,)]
                (root/'ack-group-active').touch();(root/'finish-group-active').touch()
                wait(lambda:status(accepted,'settled'))
                with lock: updates.append(copy.deepcopy(matching))
                threading.Event().wait(.15)
                assert len([r for r in rpc() if r.get('method')=='turn/start']) == starts_before+2
                # The next ordinary input crosses to the other address on the same thread.
                group,_=group_input('ordinary-next',epoch); ordinary=submit(group)
                wait(lambda:status(ordinary,'settled'))
                latest=json.loads(query('SELECT snapshot_json FROM turn_settings ORDER BY turn_id DESC LIMIT 1')[0][0])
                assert latest['revision']==5 and latest['effort']=='low'
                wait(lambda:query('SELECT lane_state FROM shared_dialog_links') == [('idle',)])
                assert not query("SELECT update_id FROM incoming_updates WHERE status='undetermined'")
                assert not query("SELECT update_id FROM shared_dialog_claims WHERE state!='settled'")
                assert len([r for r in rpc() if r.get('method')=='turn/start']) == starts_before+3
                print(json.dumps({'scenario':'review_settings_guard_native_io','early_and_queued_drift_no_turn':True,
                    'typed_receipts':2,'new_unknown':0,'guarded_steer':0,'fresh_review_once_frozen':True,
                    'next_ordinary_group_turn':True,'shared_lane_idle':True,'provider_turns':starts_before+3}),flush=True)
                return
            # Delay provider ACK. Opposite-address work must never reach steer or queue.
            active = submit({'message': message('private-active')})
            wait(lambda: (root / 'seen-private-active').exists())
            if dialog_controls:
                frozen = query('SELECT snapshot_json,digest FROM turn_settings ORDER BY turn_id DESC LIMIT 1')[0]
                snapshot = json.loads(frozen[0]); assert snapshot['revision'] == 2
                changed, stale_request = dialog('setModel',params={'expectedRevision':2,'value':'alternate-model'})
                assert changed['result']['revision'] == 3
                changed_effort, _ = dialog('setEffort',params={'expectedRevision':3,'value':'high'})
                assert changed_effort['result']['revision'] == 4
                assert query('SELECT snapshot_json,digest FROM turn_settings ORDER BY turn_id DESC LIMIT 1')[0] == frozen
                stale_request['requestNonce'] = str(uuid.uuid4()); stale_request['source']['sourceReceipt'] = str(uuid.uuid4())
                denied, _ = dialog('setModel',envelope=stale_request)
                assert 'error' in denied
                before = query('SELECT revision,model,effort FROM dialog_settings')
                denied, _ = dialog('setModel',params={'expectedRevision':4,'value':'not-in-catalog'})
                assert 'error' in denied and query('SELECT revision,model,effort FROM dialog_settings') == before
                foreign = dict(stale_request); foreign['requestNonce']=str(uuid.uuid4()); foreign['bindingEpoch'] += 1
                denied,_ = dialog('setModel',envelope=foreign); assert 'error' in denied
                assert not query('SELECT * FROM users WHERE tg_user_id=200')
                for invalid in ['missing-value','expired-source','mixed-envelope','owner-denied']:
                    bad=json.loads(json.dumps(stale_request)); bad['requestNonce']=str(uuid.uuid4()); bad['source']['sourceReceipt']=str(uuid.uuid4()); bad['params']={'expectedRevision':4,'value':'high'}; bad['kind']='setEffort'
                    if invalid=='missing-value':bad['params'].pop('value')
                    if invalid=='expired-source':bad['source']['expiresAt']=bad['source']['receivedAt']
                    if invalid=='owner-denied':bad['ownerId']=999
                    envelope={'brazikai_dialog_control':bad}
                    if invalid=='mixed-envelope':envelope['message']=message('must not dispatch')
                    rid=submit(envelope)
                    wait(lambda:status(rid,'handled'))
                    assert controls[bad['requestNonce']]['error']['code']=='DIALOG_UNAVAILABLE'
                assert not query("SELECT update_id FROM incoming_updates WHERE status='undetermined'")
                assert query('SELECT count(*) FROM dialog_settings WHERE revision=4') == [(1,)]
            rejected, _ = group_input('group-preack', epoch)
            rejected_id = submit(rejected)
            wait(lambda: status(rejected_id, 'handled'))
            assert len([r for r in rpc() if r.get('method') == 'turn/start']) == 2
            assert not [r for r in rpc() if r.get('method') == 'turn/steer']
            (root / 'ack-private-active').touch()
            followup = submit({'message': message('same-address followup')})
            wait(lambda: status(followup, 'started'), lambda: (query('SELECT update_id,status FROM incoming_updates'), rpc()))
            assert len([r for r in rpc() if r.get('method') == 'turn/steer']) == 1
            # A completed provider turn still owns its address throughout terminal HTTP.
            final_release.clear()
            (root / 'finish-private-active').touch()
            wait(final_waiting.is_set, lambda: {'rpc':rpc(),'calls':[c for c in calls if c[0]!='getUpdates'][-20:],'inputs':query('SELECT update_id,status FROM incoming_updates'),'turns':query('SELECT id,status FROM turns')})
            rejected, _ = group_input('group-terminal', epoch)
            terminal_id = submit(rejected)
            wait(lambda: status(terminal_id, 'handled'))
            assert query('SELECT lane_state FROM shared_dialog_links') == [('busy',)]
            final_release.set()
            wait(lambda: query('SELECT lane_state FROM shared_dialog_links') == [('idle',)])
            # Explicit new input after idle succeeds in the other address on the SAME thread.
            (root / 'ack-group-active').touch()
            (root / 'finish-group-active').touch()
            # The prepared marker is deliberately the full provider input in this native-only fixture.
            group, _ = group_input('group-active', epoch)
            gid = submit(group)
            wait(lambda: status(gid, 'settled'), lambda: (query('SELECT update_id,status FROM incoming_updates'), rpc()))
            if dialog_controls:
                for command in ['/model synthetic-model','/think medium']:
                    cid=submit({'message':message(command)})
                    wait(lambda:status(cid,'handled'),lambda:query('SELECT update_id,status FROM incoming_updates'))
                owner, _=dialog('readSettings','100:0',100)
                member, _=dialog('readSettings')
                assert owner['result']['revision']==member['result']['revision']==6
                assert owner['result']['digest']==member['result']['digest']
                assert member['result']['model']=='synthetic-model' and member['result']['effort']=='medium'
            (root / 'ack-private-again').touch()
            (root / 'finish-private-again').touch()
            last = submit({'message': message('private-again')})
            wait(lambda: status(last, 'settled'))
            starts = [r for r in rpc() if r.get('method') == 'turn/start']
            assert len(starts) == 4
            assert {r['params']['threadId'] for r in starts} == {'native-shared-exact'}
            assert query('SELECT chat_id,thread_id,codex_thread_id FROM sessions ORDER BY chat_id') == [(-100, 7, 'native-shared-exact'), (100, 0, 'native-shared-exact')]
            for label, chat, topic in [('private-active', 100, 0), ('group-active', -100, 7), ('private-again', 100, 0)]:
                sent = [p for method, p in calls if method in ('sendMessage', 'editMessageText') and 'final/' + label in html.unescape(p.get('text', ''))]
                assert sent and all(p['chat_id'] == chat and p.get('message_thread_id', 0) == topic for p in sent), (label, sent)
            if dialog_controls:
                assert [(r['params']['model'],r['params']['effort']) for r in starts] == [('synthetic-model','low'),('synthetic-model','low'),('alternate-model','high'),('synthetic-model','medium')]
                assert query('SELECT model,reasoning_effort FROM sessions ORDER BY id') == [(None,None),(None,None)]
                assert query('SELECT count(*) FROM turn_settings') == [(4,)]
            for command in ['/new', '/cd /other', '/clear', '/attach other', '/unlink', '/transfer', '/rebind'] + ([] if dialog_controls else ['/model other']):
                before = query('SELECT id,codex_thread_id,cwd,model FROM sessions ORDER BY id')
                cid = submit({'message': message(command)})
                wait(lambda: status(cid, 'handled'))
                assert query('SELECT id,codex_thread_id,cwd,model FROM sessions ORDER BY id') == before
            assert 'error' in control('newGroup', {'scope': '-100:7'})
            assert control('sharedSession', {'scope': '100:0'})['result']['laneStatus'] == 'idle'
            if not dialog_controls:
                current=control('session',{'scope':'-100:7'})['result']
                now=int(time.time()*1000)
                denied=submit({'brazikai_dialog_control':{'version':1,'requestNonce':str(uuid.uuid4()),'ownerId':100,'actorId':200,'scope':'-100:7',
                    'sessionId':current['sessionId'],'bindingEpoch':current['bindingEpoch'],'groupEpoch':current['groupEpoch'],'threadId':current['threadId'],'cwd':current['cwd'],
                    'source':{'realUpdateId':counter+1000,'sourceReceipt':str(uuid.uuid4()),'membershipRevision':1,'receivedAt':now,'expiresAt':now+60000},'kind':'setEffort','params':{'expectedRevision':0,'value':'high'}}})
                wait(lambda:status(denied,'handled'))
                assert query('SELECT count(*) FROM dialog_settings') == [(0,)]
                assert query('SELECT count(*) FROM dialog_control_receipts') == [(0,)]
                assert len([r for r in rpc() if r.get('method')=='turn/start']) == 4
            assert not query("SELECT update_id FROM incoming_updates WHERE status='undetermined'")
            print(json.dumps({'scenario': 'dialog_controls_native_io' if dialog_controls else 'shared_dialog_native_io', 'same_thread_private_group_private': True,
                              'pre_ack_and_terminal_opposite_busy': True, 'same_address_steer': True,
                              'addressed_outputs': True, 'linked_controls_rejected': True, 'dialog_controls':dialog_controls, 'provider_turns': len(starts)}), flush=True)
        finally:
            final_release.set()
            for label in ['initial', 'private-active', 'group-active', 'private-again']:
                (root / ('finish-' + label)).touch()
                (root / ('ack-' + label)).touch()
            process.terminate()
            try:
                _, error = process.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                _, error = process.communicate(timeout=5)
            server.shutdown()
            server.server_close()
            if sys.exc_info()[0]:
                print(error[-3000:], file=sys.stderr)


if __name__ == '__main__':
    main(str(pathlib.Path(sys.argv[1]).resolve()), any(flag in sys.argv[2:] for flag in ['--dialog-controls','--exclusive-transfer','--review-settings-guard','--review-settings-prelink','--used-group-new-link']), '--exclusive-transfer' in sys.argv[2:], '--review-settings-guard' in sys.argv[2:], '--review-settings-prelink' in sys.argv[2:], '--used-group-new-link' in sys.argv[2:], str(pathlib.Path(sys.argv[sys.argv.index('--legacy-new-binary')+1]).resolve()) if '--legacy-new-binary' in sys.argv[2:] else None)
