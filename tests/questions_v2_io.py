#!/usr/bin/env python3
"""Opt-in per-question lifecycle using only synthetic localhost Telegram/native RPC.

The legacy questions_io.py contract is unchanged and remains a required gate.
"""
import base64
import hashlib
import html
import json
import pathlib
import struct
import sys
import threading
import time
from questions_io import Journey


class Questions(Journey):
    def __init__(self, binary, mode):
        self.turn_count = 0
        self.connections = []
        super().__init__(binary, mode)
        self.config.write_text(self.config.read_text().replace('[telegram]', '[telegram]\nquestions_v2=true'))
        if mode=='v2_broker' or mode.startswith('retention_'):
            owner=self
            base=self.telegram.RequestHandlerClass
            class Broker(base):
                def do_POST(self):
                    if self.path.endswith('/brazikaiQuestionCapabilities'):
                        self.rfile.read(int(self.headers.get('Content-Length','0')))
                        capability={'protocol':'brazikai-question','schema':2,'outbound_receipts':True,'qualified_replies':True}
                        if mode.startswith('retention_'): capability['question_retention']={'schema':1,'staged_enqueue':True,'control_validity':1,'qualified_shim_recheck':True,'issuer':owner.retention_issuer}
                        body=json.dumps({'ok':True,'result':capability}).encode()
                        self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
                    elif self.path.endswith('/brazikaiQuestionRetentionProof'):
                        request=json.loads(self.rfile.read(int(self.headers.get('Content-Length','0'))))
                        result=owner.retention_proof(request)
                        unavailable=mode=='retention_confirmation_restart' and request['purpose']=='confirm_binding' and not getattr(owner,'confirmation_unavailable_consumed',False)
                        if unavailable:owner.confirmation_unavailable_consumed=True
                        body=json.dumps({'ok':False,'description':'synthetic lost confirmation response'} if unavailable else {'ok':True,'result':result}).encode()
                        self.send_response(503 if unavailable else 200);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
                    else:super().do_POST()
            self.telegram.RequestHandlerClass=Broker
            self.config.write_text(self.config.read_text().replace('[telegram]','[telegram]\ntrusted_broker=true'))

        if mode.startswith('retention_'):
            self.retention_issuer={'installation':'functional-fixture','worker':'own-worker','provider':'codex'}
            self.retention_target=None
            self.retention_chain=[]
            self.retention_inputs={}
            self.retention_calls=[]
            self.config.write_text(self.config.read_text().replace('[telegram]', '[telegram]\nquestion_retention_v1=true\nquestion_retention_issuer_installation="functional-fixture"\nquestion_retention_issuer_worker="own-worker"\nquestion_retention_issuer_provider="codex"'))

    @staticmethod
    def canonical(value):
        return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'))

    @classmethod
    def digest(cls,value):
        return hashlib.sha256(cls.canonical(value).encode()).hexdigest()

    @staticmethod
    def text_digest(value):return hashlib.sha256(value.encode()).hexdigest()

    def retention_proof(self,r):
        # Ordinary fake issuer reads native state; only native Store applies its binding CAS.
        self.retention_calls.append(dict(r))
        if r['purpose']=='prepare_binding':
            row=self.row('SELECT id,codex_thread_id,question_epoch,manual_generation FROM sessions WHERE chat_id=? AND thread_id=?',(r['chat_id'],r['topic_id']))[0]
            assert row==(r['session_id'],r['source_thread'],r['source_binding_epoch'],r['manual_generation'])
            chain=self.retention_chain
            offset=next(i for i,e in enumerate(chain) if e['source_thread']==r['source_thread'])
            chain=chain[offset:]
            assert chain[-1]['target_thread']==r['target_thread']==self.retention_target
            result={**r,'status':'verified-target','issuer':self.retention_issuer,'transition_id':'fixture-transition-'+str(row[2]),'native_edge_id':None,'target_binding_epoch':row[2]+1,'source_provider_epoch':chain[0]['source_provider_epoch'],'target_provider_epoch':chain[-1]['target_provider_epoch'],'chain':chain,'chain_sha256':self.digest(chain)}
            self.retention_prepared=dict(result)
            return result
        if r['purpose']=='confirm_binding':
            row=self.row('SELECT e.edge_id,e.transition_id,s.question_epoch,s.manual_generation,s.codex_thread_id,e.state FROM question_retention_edges e JOIN sessions s ON s.id=e.session_id WHERE e.edge_id=?',(r['native_edge_id'],))[0]
            assert row==(r['native_edge_id'],r['transition_id'],r['target_binding_epoch'],r['manual_generation'],self.retention_target,'applied')
            return {**self.retention_prepared,'purpose':'confirm_binding','status':'native-confirmed','native_edge_id':r['native_edge_id']}
        assert r['purpose']=='answer'
        q=self.row('SELECT q.session_id,q.owner_id,q.chat_id,q.topic_id,q.local_turn,q.binding_epoch,q.manual_generation,q.request_id,q.request_json,q.revoked,i.question_index,i.message_id FROM question_sets_v2 q JOIN question_items_v2 i USING(token) WHERE q.token=? AND i.question_id=?',(r['request_key'],r['question_id']))[0]
        sid,owner,chat,topic,parent,origin_epoch,generation,rid,raw,revoked,index,msg=q
        assert not revoked and (sid,owner,chat,topic,origin_epoch,generation,msg)==(r['session_id'],r['owner_id'],r['chat_id'],r['topic_id'],r['origin_binding_epoch'],r['manual_generation'],r['original_message_id'])
        native=json.loads(raw)
        origin={'request_key':r['request_key'],'session_id':sid,'owner_id':owner,'chat_id':chat,'topic_id':topic,'parent_local_turn_id':parent,'origin_binding_epoch':origin_epoch,'manual_generation':generation,'origin_thread':native['threadId'],'native_request_id':json.loads(rid),'question_id':r['question_id'],'question_index':index,'question_message_id':msg,'request':native}
        current=self.row('SELECT codex_thread_id,question_epoch,manual_generation FROM sessions WHERE id=?',(sid,))[0]
        assert current==(r['current_thread'],r['current_binding_epoch'],generation)
        source=self.retention_inputs[r['original_answer_update_id']]
        target=self.retention_target or current[0]
        chain=self.retention_chain
        epoch=lambda n:f'10000000-0000-4000-8000-{n:012d}'
        result={**r,'status':'native-confirmed' if target==current[0] else 'verified-target','issuer':self.retention_issuer,'grant_id':'fixture-grant-'+str(r['original_answer_update_id']),'transition_id':None if not chain else 'fixture-transition-'+str(origin_epoch),'target_binding_epoch':current[1] if target==current[0] else current[1]+1,'target_thread':target,'source_provider_epoch':chain[0]['source_provider_epoch'] if chain else epoch(1),'target_provider_epoch':chain[-1]['target_provider_epoch'] if chain else epoch(1),'chain':chain,'chain_sha256':self.digest(chain),'origin_sha256':self.digest(origin),'control_validity':{'schema':1,'kind':'durable-text','manual_generation':generation,'expires_at':None},'answer_source':source,'qualified_shim_recheck':True}
        assert source['normalized_answer_sha256']==r['normalized_answer_sha256']
        if r['stage']=='provider_write':
            if chain:assert self.row('SELECT state FROM question_retention_edges ORDER BY edge_id DESC LIMIT 1')==[('confirmed',)]
            items=self.row('SELECT question_id,question_index,revision,answer FROM question_items_v2 WHERE token=? ORDER BY question_index',(r['request_key'],))
            aggregate=[]
            for qid,qi,revision,answer in items:
                receipts=self.row('SELECT update_id,revision,receipt_key,value FROM question_answer_receipts_v2 WHERE token=? AND question_id=? ORDER BY revision,update_id',(r['request_key'],qid))
                aggregate.append({'question_id':qid,'question_index':qi,'revision':revision,'answers':[] if answer is None else [answer],'source_receipts':[{'update_id':u,'revision':v,'receipt_key':key,'value_sha256':self.text_digest(value)} for u,v,key,value in receipts]})
            assert r['answer_set_sha256']==self.digest(aggregate)
        return result

    def admit(self,text=None,**kwargs):
        # Publish one complete synthetic update under the same queue lock used by polling.
        with self.lock:
            update=super().admit(text,**kwargs)
            if (self.mode=='v2_broker' or self.mode.startswith('retention_')) and kwargs.get('reply'):
                origin=next(m[1]['brazikai_question'] for m in self.messages if m[0]['message_id']==kwargs['reply'])
                self.updates[-1]['brazikai_question_reply']={'schema':3 if self.mode.startswith('retention_') else 2,'request_key':origin['request_key'],
                    'question_id':origin['question_id'],'message_id':kwargs['reply'],'revision':1}
            if self.mode.startswith('retention_'):
                raw=self.updates[-1]
                now=int(time.time()*1000)
                source={'real_update_id':update,'virtual_update_id':update,'sidecar_sha256':self.digest(raw),'received_at':now,'expires_at':now+120000,'normalized_answer_sha256':self.text_digest(text.strip() if text else 'Yes')}
                if kwargs.get('callback'):
                    callback=raw['callback_query'];control,data=kwargs['callback'];option=int(data.rsplit(':',1)[1])
                    source.update(kind='callback_option',callback_query_id=callback['id'],question_message_id=control['message_id'],option_index=option,rawcanonicaloption_label_sha256=self.text_digest('Yes'),source_receipt_hash=self.digest(raw),callback_data_sha256=self.text_digest(data),question_revision=1)
                else:source.update(kind='complete_asr' if self.mode=='retention_asr' else 'direct_text',message_id=raw['message']['message_id'])
                self.retention_inputs[update]=source
            return update

    def controls(self, index, topic=7):
        with self.lock:
            rows = [m for m in self.messages if f'Вопрос {index} из 3.' in html.unescape(m[1]['text'])
                    and m[0]['message_thread_id'] == topic and 'inline_keyboard' in m[1].get('reply_markup', {})]
            return rows[-1] if rows else None

    def native_connection(self, sock):
        stream = sock.makefile('rb')
        headers = {}
        while True:
            line = stream.readline()
            if line == b'\r\n': break
            if not line: return
            if b':' in line:
                key, value = line.split(b':', 1); headers[key.strip().lower()] = value.strip()
        accept = base64.b64encode(hashlib.sha1(headers[b'sec-websocket-key'] +
                    b'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest())
        sock.sendall(b'HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+accept+b'\r\n\r\n')
        thread, turn = None, None
        send_lock=threading.Lock()
        def send(value):
            data=json.dumps(value).encode()
            with send_lock:sock.sendall((bytes([129,len(data)]) if len(data)<126 else b'\x81\x7e'+struct.pack('!H',len(data)))+data)
        def event(method, params):
            send({'method':method,'params':{'threadId':thread,'turnId':turn,**params}})
        def finish():
            event('item/completed',{'item':{'type':'agentMessage','id':'final-'+turn,'phase':'final_answer','text':'Synthetic question lifecycle completed.'}})
            event('turn/completed',{'turn':{'id':turn,'status':'completed'}})
        while True:
            first=stream.read(2)
            if len(first)<2:return
            opcode,size=first[0]&15,first[1]&127
            if size==126:size=struct.unpack('!H',stream.read(2))[0]
            elif size==127:size=struct.unpack('!Q',stream.read(8))[0]
            mask=stream.read(4);data=stream.read(size)
            if opcode==8:return
            if opcode!=1:continue
            request=json.loads(bytes(v^mask[i%4] for i,v in enumerate(data)))
            with self.lock:self.rpc.append(request)
            method,rid,p=request.get('method'),request.get('id'),request.get('params',{})
            if method is None:
                self.answers.append(request)
                event('serverRequest/resolved',{'requestId':'request-three'})
                finish()
            elif method=='initialize':send({'id':rid,'result':{}})
            elif method=='collaborationMode/list':send({'id':rid,'result':{'data':[{'mode':'plan'}]}})
            elif method in ('thread/start','thread/resume'):
                thread=(self.retention_target if self.mode.startswith('retention_') else None) or p.get('threadId') or 'same-native-thread'
                send({'id':rid,'result':{'thread':{'id':thread,'turns':[]},'model':'fixture-model'}})
            elif method=='turn/start':
                with self.lock:self.turn_count+=1;number=self.turn_count
                turn=f'turn-{number}'
                send({'id':rid,'result':{'turn':{'id':turn}}})
                event('turn/started',{'turn':{'id':turn}})
                if number==1:
                    self.complete_parent=lambda:(event('serverRequest/resolved',{'requestId':'request-three'}),finish())
                    questions=[{'id':qid,'header':'Same header','question':'Same visible question <&> 🌿',
                        'options':[{'label':'Yes','description':'Synthetic choice'}]} for qid in ('first','second','third')]
                    send({'id':'request-three','method':'item/tool/requestUserInput','params':{
                        'threadId':thread,'turnId':turn,'itemId':'three-items','isBlocking':self.mode in ('v2_open','v2_cancel','retention_open'),'questions':questions}})
                    if self.mode in ('v2_unresolved','retention_unresolved'):
                        sock.sendall(b'\x88\x00');return
                    if self.mode not in ('v2_open','v2_partial','v2_cancel','retention_open'):finish()
                elif number>=3:finish()
                else:self.finish_late=finish
            elif method=='turn/steer':
                if self.mode=='v2_rejected':send({'id':rid,'error':{'code':-32602,'message':'synthetic known steer rejection'}})
                else:
                    send({'id':rid,'result':{'turnId':turn}})
                    finish()
            elif method=='turn/interrupt':
                send({'id':rid,'result':{}})
                event('turn/completed',{'turn':{'id':turn,'status':'interrupted'}})
            elif rid is not None:send({'id':rid,'result':{}})


def run(binary, mode):
    j=Questions(binary,mode)
    try:
        j.start();j.admit('/plan synthetic questions')
        j.wait(lambda:all(j.controls(i) for i in (1,2,3)))
        controls=[j.controls(i) for i in (1,2,3)]
        assert len({c[0]['message_id'] for c in controls})==3
        # controls() observes the HTTP handler before its response is consumed.
        # Native receipt persistence is a later boundary, not implied by the three requests.
        j.wait(lambda:j.row('SELECT COUNT(*) FROM question_items_v2 WHERE delivery="received"')==[(3,)])
        assert j.row('SELECT COUNT(*) FROM question_items_v2 WHERE delivery="received"')==[(3,)]
        for _,payload in controls:
            assert payload['text'].startswith('<b>Вопрос от Codex</b>\n<i>Дайте ответ')
            assert '&lt;&amp;&gt;' in payload['text'] and '🌿' in payload['text']
            if mode=='v2_broker':
                origin=payload['brazikai_question']
                assert origin['schema']==2 and origin['revision']==1 and origin['question_count']==3
                assert origin['owner_user_id']==100 and origin['native_thread_id']=='same-native-thread'
                assert origin['native_request_id']=='request-three' and origin['item_id']=='three-items'
            else:assert 'brazikai_question' not in payload  # Direct Telegram has no private extension.
        starts=lambda:[r for r in j.rpc if r.get('method')=='turn/start']
        if mode=='v2_cancel':
            j.admit(callback=j.button(controls[0],':cancel'))
            j.wait(lambda:j.row('SELECT status FROM turns')==[('cancelled',)])
            held=j.admit('Cancelled reply',reply=controls[1][0]['message_id'])
            j.wait(lambda:j.row('SELECT status FROM incoming_updates WHERE update_id=?',(held,))==[('handled',)])
            assert len(starts())==1 and not j.answers
        elif mode=='v2_open':
            wrong_owner=j.admit('Other owner',user=101,reply=controls[0][0]['message_id'])
            wrong_topic=j.admit('Other topic',topic=8,reply=controls[0][0]['message_id'])
            j.wait(lambda:all(j.row('SELECT status FROM incoming_updates WHERE update_id=?',(i,))==[('handled',)] for i in (wrong_owner,wrong_topic)))
            assert len(starts())==1 and not j.answers
            q2=j.admit(callback=j.button(controls[1],':0'))
            j.wait(lambda:j.row('SELECT answer FROM question_items_v2 WHERE question_id="second"')==[('Yes',)])
            duplicate=j.admit(callback=j.button(controls[1],':0'))
            q1=j.admit('First text',reply=controls[0][0]['message_id'])
            j.wait(lambda:j.row('SELECT COUNT(*) FROM question_answer_receipts_v2')==[(2,)])
            assert not j.answers and len(starts())==1
            q3=j.admit('/stop is this literal answer',reply=controls[2][0]['message_id'])
            j.wait(lambda:len(j.answers)==1 and j.row('SELECT status FROM turns')==[('completed',)])
            assert j.answers[0]['result']['answers']=={'first':{'answers':['First text']},'second':{'answers':['Yes']},'third':{'answers':['/stop is this literal answer']}}
            assert j.row('SELECT update_id FROM question_answer_receipts_v2 ORDER BY update_id')==[(q2,),(q1,),(q3,)]
            assert j.row('SELECT status FROM incoming_updates WHERE update_id=?',(duplicate,))==[('handled',)]
            assert len(starts())==1
            assert not [r for r in j.rpc if r.get('method')=='turn/interrupt']
        else:
            if mode=='v2_unresolved':
                j.wait(lambda:j.row('SELECT status FROM turns')==[('failed',)])
                held=j.admit('Unresolved reply',reply=controls[0][0]['message_id'])
                j.wait(lambda:j.row('SELECT status FROM incoming_updates WHERE update_id=?',(held,))==[('handled',)])
                assert len(starts())==1 and not j.answers
                print(json.dumps({'scenario':mode,'unknown_held':True,'new_turns':0}),flush=True)
                return
            if mode=='v2_partial':
                saved=j.admit('Saved second',reply=controls[1][0]['message_id'])
                j.wait(lambda:j.row('SELECT status FROM incoming_updates WHERE update_id=?',(saved,))==[('question_saved',)])
                j.complete_parent()
            j.wait(lambda:j.row('SELECT status FROM turns')==[('completed',)])
            if mode=='v2_restart':j.stop();j.start()
            if mode=='v2_stop':
                stop=j.admit('/stop')
                j.wait(lambda:j.row('SELECT revoked FROM question_sets_v2')==[(1,)])
                reply=j.admit('No automatic resume',reply=controls[0][0]['message_id'])
                j.wait(lambda:j.row('SELECT status FROM incoming_updates WHERE update_id=?',(reply,))==[('handled',)])
                assert len(starts())==1 and not j.answers
            else:
                first_index=0 if mode=='v2_partial' else 1
                next_index=2 if mode=='v2_partial' else 0
                j.admit('Late initial',reply=controls[first_index][0]['message_id'])
                j.wait(lambda:len(starts())==2)
                if mode=='v2_partial':
                    assert 'Saved second' in starts()[1]['params']['input'][0]['text']
                following=j.admit('Late following',reply=controls[next_index][0]['message_id'])
                if mode=='v2_rejected':
                    j.wait(lambda:j.row('SELECT status FROM incoming_updates WHERE update_id=?',(following,))==[('queued',)])
                    assert len(starts())==2, 'following work must wait for the current turn'
                    j.finish_late()
                    j.wait(lambda:len(starts())==3 and j.row('SELECT status FROM turns ORDER BY id')==[('completed',)]*3)
                else:
                    j.wait(lambda:len([r for r in j.rpc if r.get('method')=='turn/steer'])==1 and j.row('SELECT status FROM turns ORDER BY id')==[('completed',),('completed',)])
                if mode=='v2_partial':
                    j.wait(lambda:j.row('SELECT status FROM incoming_updates WHERE update_id=?',(saved,))==[('settled',)])
                j.admit('Late third',reply=controls[2][0]['message_id'])
                expected=4 if mode=='v2_rejected' else 3
                j.wait(lambda:len(starts())==expected and j.row('SELECT status FROM turns ORDER BY id')==[('completed',)]*expected)
                duplicate=j.admit('Late third',reply=controls[2][0]['message_id'])
                j.wait(lambda:j.row('SELECT status FROM incoming_updates WHERE update_id=?',(duplicate,))==[('handled',)])
                assert len(starts())==expected and not j.answers
                assert {r['params']['threadId'] for r in starts()}=={'same-native-thread'}
                assert len([r for r in j.rpc if r.get('method')=='thread/start'])==1
                assert 'Late answer' in starts()[1]['params']['input'][0]['text']
        print(json.dumps({'scenario':mode,'three_canonical_questions':True,'same_thread':True,'stale_rpc_responses':0}),flush=True)
    finally:j.close()


def retention_run(binary,mode):
    j=Questions(binary,mode)
    try:
        j.start();j.admit('/plan synthetic retained questions')
        j.wait(lambda:all(j.controls(i) for i in (1,2,3)))
        j.wait(lambda:j.row('SELECT COUNT(*) FROM question_items_v2 WHERE delivery="received"')==[(3,)])
        if mode not in ('retention_open','retention_unresolved'):j.wait(lambda:j.row('SELECT status FROM turns')==[('completed',)])
        controls=[j.controls(i) for i in (1,2,3)]
        if mode in ('retention_stop','retention_unresolved'):
            if mode=='retention_stop':
                j.admit('/stop')
                j.wait(lambda:j.row('SELECT revoked FROM question_sets_v2')==[(1,)])
            else:j.wait(lambda:j.row('SELECT status FROM turns')==[('failed',)])
            held=j.admit('Held retained answer',reply=controls[0][0]['message_id'])
            j.wait(lambda:j.row('SELECT status FROM incoming_updates WHERE update_id=?',(held,))==[('handled',)])
            assert len([r for r in j.rpc if r.get('method')=='turn/start'])==1 and not j.answers
            assert not j.row('SELECT update_id FROM question_answer_receipts_v2')
            print(json.dumps({'scenario':mode,'known_stop_or_unknown_held':True,'provider_replay':False}),flush=True)
            return
        if mode=='retention_open':
            j.admit(callback=j.button(controls[1],':0'))
            j.admit('First complete answer',reply=controls[0][0]['message_id'])
            j.wait(lambda:j.row('SELECT COUNT(*) FROM question_answer_receipts_v2')==[(2,)])
            assert not j.answers
            j.admit('Third complete answer',reply=controls[2][0]['message_id'])
            j.wait(lambda:len(j.answers)==1 and j.row('SELECT status FROM turns')==[('completed',)])
            assert j.answers[0]['result']['answers']=={'first':{'answers':['First complete answer']},'second':{'answers':['Yes']},'third':{'answers':['Third complete answer']}}
            writes=[r for r in j.retention_calls if r.get('stage')=='provider_write']
            assert len(writes)==3 and {r['dispatch_kind'] for r in writes}=={'answers'}
            assert len({r['answer_set_sha256'] for r in writes})==1
            print(json.dumps({'scenario':mode,'full_map_once':True,'all_current_sources_and_aggregate_verified':True}),flush=True)
            return
        before=j.row('SELECT question_epoch,manual_generation FROM sessions')[0]
        if mode=='retention_restart':j.stop();j.start()
        epoch=lambda n:f'10000000-0000-4000-8000-{n:012d}'
        j.retention_target='owned-target-3'
        j.retention_chain=[{'cutover_id':n,'source_provider_epoch':epoch(n),'target_provider_epoch':epoch(n+1),'source_thread':'same-native-thread' if n==1 else 'owned-target-2','target_thread':'owned-target-'+str(n+1),'checkpoint_sha256':str(n)*64} for n in (1,2)]
        first=j.admit(callback=j.button(controls[0],':0')) if mode=='retention_callback' else j.admit('Fresh complete ASR' if mode=='retention_asr' else 'Fresh retained text',reply=controls[0][0]['message_id'])
        starts=lambda:[r for r in j.rpc if r.get('method')=='turn/start']
        if mode=='retention_confirmation_restart':
            j.wait(lambda:j.row('SELECT state FROM question_retention_edges')==[('applied',)] and j.row('SELECT status FROM turns ORDER BY id')==[('completed',),('failed',)] and j.row('SELECT status FROM incoming_updates WHERE update_id=?',(first,))==[('undetermined',)])
            assert len(starts())==1
            before_status=j.row('SELECT status FROM incoming_updates WHERE update_id=?',(first,))
            assert before_status==[('undetermined',)]
            j.stop();j.start()
            j.wait(lambda:j.row('SELECT state FROM question_retention_edges')==[('confirmed',)])
            assert len(starts())==1 and not j.answers
            assert j.row('SELECT status FROM incoming_updates WHERE update_id=?',(first,))==before_status
            held=j.admit('Fresh reply after uncertain dispatch',reply=controls[1][0]['message_id'])
            j.wait(lambda:j.row('SELECT status FROM incoming_updates WHERE update_id=?',(held,))==[('handled',)])
            assert len(starts())==1 and not j.answers
            assert len([r for r in j.retention_calls if r['purpose']=='confirm_binding'])==2
            print(json.dumps({'scenario':mode,'startup_confirmation_without_ingress_trigger':True,'unknown_input_unchanged':True,'provider_replay':False}),flush=True)
            return
        j.wait(lambda:len(starts())==2)
        assert starts()[1]['params']['threadId']=='owned-target-3'
        prompt=starts()[1]['params']['input'][0]['text']
        assert 'same logical conversation' in prompt and 'fixture-transition' not in prompt and epoch(1) not in prompt
        assert j.row('SELECT question_epoch,manual_generation FROM sessions')==[(before[0]+1,before[1])]
        assert j.row('SELECT state FROM question_retention_edges')==[('confirmed',)]
        assert j.row('SELECT update_id FROM question_retention_answers')==[(first,)]
        following=j.admit('Following retained text',reply=controls[1][0]['message_id'])
        j.wait(lambda:len([r for r in j.rpc if r.get('method')=='turn/steer'])==1 and j.row('SELECT status FROM turns ORDER BY id')==[('completed',),('completed',)])
        assert len(starts())==2 and not j.answers
        assert {r['stage'] for r in j.retention_calls if r['purpose']=='answer'}=={'enqueue','provider_write'}
        assert any(r.get('dispatch_kind')=='steer' and r.get('stage')=='provider_write' for r in j.retention_calls)
        print(json.dumps({'scenario':mode,'owned_two_cutovers_one_native_cas':True,'manual_generation_preserved':True,'fresh_source':True,'qualified_steer':True}),flush=True)
    finally:j.close()


if __name__=='__main__':
    for mode in sys.argv[2:] or ['v2_open','v2_late','v2_restart','v2_stop','v2_partial','v2_unresolved','v2_cancel','v2_broker','v2_rejected','retention_text','retention_callback','retention_asr','retention_restart','retention_open','retention_stop','retention_unresolved','retention_confirmation_restart']:
        (retention_run if mode.startswith('retention_') else run)(str(pathlib.Path(sys.argv[1]).resolve()),mode)
