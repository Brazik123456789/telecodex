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
from questions_io import Journey


class Questions(Journey):
    def __init__(self, binary, mode):
        self.turn_count = 0
        self.connections = []
        super().__init__(binary, mode)
        self.config.write_text(self.config.read_text().replace('[telegram]', '[telegram]\nquestions_v2=true'))
        if mode=='v2_broker':
            base=self.telegram.RequestHandlerClass
            class Broker(base):
                def do_POST(self):
                    if self.path.endswith('/brazikaiQuestionCapabilities'):
                        self.rfile.read(int(self.headers.get('Content-Length','0')))
                        body=json.dumps({'ok':True,'result':{'protocol':'brazikai-question','schema':2,'outbound_receipts':True,'qualified_replies':True}}).encode()
                        self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
                    else:super().do_POST()
            self.telegram.RequestHandlerClass=Broker
            self.config.write_text(self.config.read_text().replace('[telegram]','[telegram]\ntrusted_broker=true'))

    def admit(self,text=None,**kwargs):
        # Publish one complete synthetic update under the same queue lock used by polling.
        with self.lock:
            update=super().admit(text,**kwargs)
            if self.mode=='v2_broker' and kwargs.get('reply'):
                origin=next(m[1]['brazikai_question'] for m in self.messages if m[0]['message_id']==kwargs['reply'])
                self.updates[-1]['brazikai_question_reply']={'schema':2,'request_key':origin['request_key'],
                    'question_id':origin['question_id'],'message_id':kwargs['reply'],'revision':1}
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
                thread=p.get('threadId') or 'same-native-thread'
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
                        'threadId':thread,'turnId':turn,'itemId':'three-items','isBlocking':self.mode in ('v2_open','v2_cancel'),'questions':questions}})
                    if self.mode=='v2_unresolved':
                        sock.sendall(b'\x88\x00');return
                    if self.mode not in ('v2_open','v2_partial','v2_cancel'):finish()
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


if __name__=='__main__':
    for mode in sys.argv[2:] or ['v2_open','v2_late','v2_restart','v2_stop','v2_partial','v2_unresolved','v2_cancel','v2_broker','v2_rejected']:
        run(str(pathlib.Path(sys.argv[1]).resolve()),mode)
