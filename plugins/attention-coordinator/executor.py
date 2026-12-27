"""Offline-only Hermes A2A 1.0 subset. No Hermes imports, profiles or tool dispatch."""
import hashlib
import http.client
import json
import os
import re
import secrets
import sqlite3
import threading
from contextlib import closing
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

_HOST = '127.0.0.1'
_CARD = '/.well-known/agent-card.json'
_LIMIT = 32768


def _encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'), sort_keys=True).encode()


def _unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError('duplicate field')
    return result


def _decode(raw):
    if not 0 < len(raw) <= _LIMIT:
        raise ValueError('invalid size')
    return json.loads(raw.decode(), object_pairs_hook=_unique)


def _require(condition):
    if not condition:
        raise ValueError('outside sandbox contract')


def _action(action):
    _require(type(action) is dict and set(action) == {'kind', 'target', 'text'})
    text = action['text']
    _require(action['kind'] == 'create_note' and action['target'] == 'sandbox')
    _require(type(text) is str and 0 < len(text) <= 2000 and text.strip() and '\0' not in text)
    return {'kind': 'create_note', 'target': 'sandbox', 'text': text}


def _card(port):
    url = f'http://{_HOST}:{port}/'
    return {'name': 'attention-sandbox', 'url': url, 'version': '1.0.0',
            'description': 'Local test notes only',
            'supportedInterfaces': [{'url': url, 'protocolBinding': 'JSONRPC',
                                     'protocolVersion': '1.0'}],
            'defaultInputModes': ['text/plain'], 'defaultOutputModes': ['text/plain'],
            'capabilities': {}, 'security': [{'bearer': []}],
            'securitySchemes': {'bearer': {'type': 'http', 'scheme': 'bearer'}},
            'skills': [{'id': 'create_note', 'name': 'Create sandbox note',
                        'description': 'Insert text only', 'tags': ['sandbox']}]}


def _message(role, mid, context, payload):
    return {'role': role, 'messageId': mid, 'contextId': context,
            'parts': [{'mediaType': 'text/plain', 'text': _encode(payload).decode()}]}


def _request(mid, action):
    msg = _message('ROLE_USER', mid, mid, action)
    return {'jsonrpc': '2.0', 'id': mid, 'method': 'SendMessage', 'params': {'message': msg}}


def _response(mid, action, note_id, timestamp):
    receipt = {'messageId': mid, 'action_sha256': hashlib.sha256(_encode(action)).hexdigest(),
               'note_id': note_id}
    msg = _message('ROLE_AGENT', 'reply-' + mid, mid, receipt)
    task = {'id': 'note-' + mid, 'contextId': mid,
            'status': {'state': 'TASK_STATE_COMPLETED', 'timestamp': timestamp, 'message': msg},
            'artifacts': [{'artifactId': mid, 'parts': msg['parts']}]}
    return {'jsonrpc': '2.0', 'id': mid, 'result': {'task': task}}


def _validate(reply, mid, action):
    status = reply['result']['task']['status']
    note_id = _decode(status['message']['parts'][0]['text'].encode())['note_id']
    _require(type(note_id) is int and 0 < note_id < 2**63)
    stamp = status['timestamp']
    datetime.strptime(stamp, '%Y-%m-%dT%H:%M:%S.%fZ')
    _require(reply == _response(mid, action, note_id, stamp))
    return {'note_id': note_id}


class A2AExecutor:
    """One allowed origin, obtained only from a locally bound sandbox."""

    def __init__(self, receiver, timeout=2.0):
        _require(isinstance(receiver, SandboxReceiver) and 0 < timeout <= 30)
        self._receiver = receiver
        self._port = receiver.server_port
        self._timeout = timeout

    def _exchange(self, body=None):
        _require(self._receiver.fileno() >= 0)
        with closing(http.client.HTTPConnection(_HOST, self._port, timeout=self._timeout)) as conn:
            headers = {'Authorization': 'Bearer ' + self._receiver.token,
                       'Content-Type': 'application/json'}
            conn.request('GET' if body is None else 'POST', _CARD if body is None else '/',
                         body, headers)
            with conn.getresponse() as response:
                _require(response.status == 200 and response.getheader('Content-Type') == 'application/json')
                _require(response.getheader('Transfer-Encoding') is None)
                size = int(response.getheader('Content-Length', '-1'))
                _require(0 < size <= _LIMIT)
                raw = response.read(size)
                _require(len(raw) == size)
                return _decode(raw)

    def execute(self, action: dict, idempotency_key: str) -> dict:
        status = 'failed'
        try:
            action = _action(action)
            _require(type(idempotency_key) is str and 0 < len(idempotency_key) <= 256
                     and idempotency_key.strip())
            mid = hashlib.sha256(idempotency_key.encode()).hexdigest()
            body = _encode(_request(mid, action))
            _require(len(body) <= _LIMIT)
            # Burn the key before even discovery. A torn claim must never be retried.
            directory = self._receiver.directory
            claim = directory / ('claim-' + mid)
            fingerprint = hashlib.sha256(body).digest()
            try:
                stream = claim.open('xb')
            except FileExistsError:
                with claim.open('rb') as existing:
                    stored = existing.read(33)
                if len(stored) != 32 or stored == fingerprint:
                    return {'status': 'unknown', 'result': None}
                return {'status': 'failed', 'result': None}
            with stream:
                stream.write(fingerprint)
                stream.flush()
                os.fsync(stream.fileno())
            fd = os.open(directory, os.O_DIRECTORY | os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
            _require(self._exchange() == _card(self._port))
            status = 'unknown'
            reply = self._exchange(body)
            return {'status': 'completed', 'result': _validate(reply, mid, action)}
        except TimeoutError:
            return {'status': 'unknown', 'result': None}
        except (ValueError, TypeError, KeyError, IndexError, AttributeError, RecursionError,
                OSError, http.client.HTTPException):
            return {'status': status, 'result': None}


class _Handler(BaseHTTPRequestHandler):
    timeout = 2

    def log_message(self, *args):
        pass

    def _reply(self, status, payload):
        raw = _encode(payload)
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _handle(self):
        try:
            _require(self.headers.get_all('Authorization') == ['Bearer ' + self.server.token])
            if self.command == 'GET':
                _require(self.path == _CARD)
                result = self.server.card()
            else:
                _require(self.path == '/' and 'Transfer-Encoding' not in self.headers)
                _require(self.headers.get_all('Content-Type') == ['application/json'])
                lengths = self.headers.get_all('Content-Length', [])
                _require(len(lengths) == 1 and 0 < int(lengths[0]) <= _LIMIT)
                raw = self.rfile.read(int(lengths[0]))
                _require(len(raw) == int(lengths[0]))
                result = self.server.receive(_decode(raw))
        except (ValueError, TypeError, KeyError, IndexError, AttributeError, RecursionError,
                OSError, sqlite3.Error):
            self._reply(400, {'jsonrpc': '2.0', 'id': None,
                              'error': {'code': -32602, 'message': 'rejected'}})
            return
        self._reply(200, result)

    def do_GET(self):
        try:
            self._handle()
        except OSError:
            pass  # Client may have timed out after commit.

    do_POST = do_GET


class SandboxReceiver(HTTPServer):
    """Use only with a private, disposable synthetic directory."""

    def __init__(self, directory):
        self.directory = Path(directory).resolve(strict=True)
        self._db = self.directory / 'sandbox.sqlite'
        _require(not self._db.is_symlink())
        with closing(sqlite3.connect(self._db)) as db:
            db.execute('CREATE TABLE IF NOT EXISTS notes ('
                       'id INTEGER PRIMARY KEY, mid TEXT UNIQUE NOT NULL, text TEXT NOT NULL)')
        self.token = secrets.token_hex(32)
        super().__init__((_HOST, 0), _Handler)

    def __enter__(self):
        self._thread = threading.Thread(target=self.serve_forever, args=(0.02,), daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *args):
        self.shutdown()
        self._thread.join()
        self.server_close()

    def executor(self, timeout=2.0):
        return A2AExecutor(self, timeout)

    def card(self):
        return _card(self.server_port)

    def receive(self, rpc):
        mid = rpc['id']
        _require(re.fullmatch('[a-f0-9]{64}', mid))
        text = rpc['params']['message']['parts'][0]['text']
        action = _action(_decode(text.encode()))
        _require(rpc == _request(mid, action))
        with closing(sqlite3.connect(self._db)) as db, db:
            cursor = db.execute('INSERT INTO notes(mid,text) VALUES (?,?)', (mid, action['text']))
            note_id = cursor.lastrowid
        stamp = datetime.now(UTC).isoformat(timespec='milliseconds').replace('+00:00', 'Z')
        return _response(mid, action, note_id, stamp)
