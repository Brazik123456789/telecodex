"""Owned loopback fixture transport; no credentials, providers or runtime policy."""
import socket
import socketserver
import pathlib
import select
import subprocess
import tempfile
import threading
import time

CONNECT_SECONDS = 5
TEARDOWN_SECONDS = 5
READINESS_SECONDS = 8
STALLED_SECONDS = 30
NORMAL_SECONDS = 18


def proxy_source(port, lifetime):
    """A connect timeout must not become an accidental idle-stream lifetime."""
    return f'''#!/usr/bin/python3
import os,socket,sys,threading,time
if sys.argv[1:]==['login','status']:
    print('Logged in using synthetic local auth'); sys.exit(0)
if sys.argv[1:]!=['app-server','proxy']: sys.exit(7)
s=socket.create_connection(('127.0.0.1',{port}),timeout={CONNECT_SECONDS})
deadline=time.monotonic()+{lifetime!r}
stopping=threading.Event()
def upload():
    try:
        while True:
            data=os.read(0,8192)
            if not data: break
            s.sendall(data)
    except OSError:
        if not stopping.is_set(): raise
    finally:
        stopping.set()
        try: s.shutdown(socket.SHUT_RDWR)
        except OSError: pass
threading.Thread(target=upload,daemon=True).start()
try:
    while True:
        remaining=deadline-time.monotonic()
        if remaining<=0: raise TimeoutError('synthetic proxy lifetime exhausted')
        s.settimeout(remaining)
        try: data=s.recv(8192)
        except OSError:
            if stopping.is_set(): break
            raise
        if not data: break
        os.write(1,data)
finally:
    stopping.set()
    s.close()
'''


class OwnedNativeServer(socketserver.ThreadingTCPServer):
    """Close fixture-owned server sockets explicitly, not by peer EOF assumptions."""
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, address, handler):
        self.active = set()
        self.active_lock = threading.Lock()
        self.stopping = threading.Event()
        self.changed = threading.Condition(self.active_lock)
        super().__init__(address, handler)

    def get_request(self):
        request, address = super().get_request()
        with self.active_lock:
            self.active.add(request)
        return request, address

    def shutdown_request(self, request):
        try:
            super().shutdown_request(request)
        finally:
            with self.active_lock:
                self.active.discard(request)
                self.changed.notify_all()

    def close_active(self):
        self.stopping.set()
        with self.active_lock:
            requests = list(self.active)
        for request in requests:
            try:
                request.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            request.close()
        with self.changed:
            if not self.changed.wait_for(lambda: not self.active, TEARDOWN_SECONDS):
                raise AssertionError(f'fixture handlers did not drain: {len(self.active)}')


def transport_probe():
    """The proxy must exit on stdin EOF even while the server is otherwise idle."""
    class Idle(socketserver.BaseRequestHandler):
        def handle(self):
            try:
                self.request.sendall(b'ready\n')
                while self.request.recv(8192):
                    pass
            except OSError:
                if not self.server.stopping.is_set(): raise
    server = OwnedNativeServer(('127.0.0.1', 0), Idle)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    process = None
    try:
        with tempfile.TemporaryDirectory(prefix='telecodex-proxy-lifetime-') as name:
            fake = pathlib.Path(name) / 'codex'
            lifetime = STALLED_SECONDS + TEARDOWN_SECONDS
            assert lifetime > STALLED_SECONDS > CONNECT_SECONDS
            fake.write_text(proxy_source(server.server_address[1], lifetime))
            fake.chmod(0o700)
            process = subprocess.Popen([str(fake),'app-server','proxy'],
                stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
            readable, _, _ = select.select([process.stdout], [], [], TEARDOWN_SECONDS)
            assert readable and process.stdout.readline() == b'ready\n', 'proxy did not connect'
            process.stdin.close()
            process.stdin = None
            output, error = process.communicate(timeout=TEARDOWN_SECONDS)
            assert process.returncode == 0 and not output and not error, (process.returncode,output,error)
    finally:
        if process is not None and process.poll() is None:
            process.kill()
            process.communicate(timeout=TEARDOWN_SECONDS)
        server.stopping.set()
        server.shutdown()
        server.close_active()
        server.server_close()
        thread.join(timeout=TEARDOWN_SECONDS)
        assert not thread.is_alive() and not server.active
    return {'stdin_eof_exited_without_idle_timeout':True,
            'owned_handlers_drained':True,
            'connect_seconds':CONNECT_SECONDS,
            'scenario_seconds':STALLED_SECONDS,
            'proxy_lifetime_seconds':STALLED_SECONDS+TEARDOWN_SECONDS}
