import hashlib
import http.client
import json
from contextlib import closing
import sqlite3
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from src import executor as ex

ACTION = {"kind": "create_note", "target": "sandbox", "text": "Проверка 📝"}


class ExecutorTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.peer = self.enterContext(ex.SandboxReceiver(self.root))
        self.client = self.peer.executor()

    def notes(self):
        with closing(sqlite3.connect(self.root / "sandbox.sqlite")) as db:
            return db.execute("SELECT text FROM notes").fetchall()

    def test_note(self):
        reply = self.client.execute(ACTION, "run:1")
        self.assertEqual(reply, {"status": "completed", "result": {"note_id": 1}})
        self.assertEqual(self.notes(), [(ACTION["text"],)])
    def test_restart_and_concurrent_calls(self):
        with patch.object(self.peer, 'receive', wraps=self.peer.receive) as post:
            with ThreadPoolExecutor(4) as pool:
                replies = list(pool.map(lambda _: self.peer.executor().execute(ACTION, 'key'), range(4)))
            self.assertEqual(sum(r['status'] == 'completed' for r in replies), 1)
            self.assertEqual(post.call_count, 1)
        with ex.SandboxReceiver(self.root) as reopened, patch.object(reopened, 'receive') as post:
            self.assertEqual(reopened.executor().execute(ACTION, 'key')['status'], 'unknown')
            other = dict(ACTION, text='other')
            self.assertEqual(reopened.executor().execute(other, 'key')['status'], 'failed')
            post.assert_not_called()

    def test_timeout_after_commit(self):
        original = self.peer.receive

        def delayed(request):
            reply = original(request)
            time.sleep(0.2)
            return reply

        with patch.object(self.peer, 'receive', side_effect=delayed) as post:
            self.assertEqual(self.peer.executor(0.08).execute(ACTION, 'k')['status'], 'unknown')
            self.assertEqual(self.client.execute(ACTION, 'k')['status'], 'unknown')
            self.assertEqual(post.call_count, 1)
        self.assertEqual(self.notes(), [(ACTION['text'],)])

    def test_discovery_timeout_consumes_key(self):
        with patch.object(self.peer, 'card', side_effect=lambda: time.sleep(0.2)):
            self.assertEqual(self.peer.executor(0.08).execute(ACTION, 'k')['status'], 'unknown')
        self.assertEqual(self.client.execute(ACTION, 'k')['status'], 'unknown')
        self.assertFalse(self.notes())

    def test_discovery_does_not_retarget(self):
        card = self.peer.card()
        card['supportedInterfaces'][0]['url'] += 'other'
        with patch.object(self.peer, 'card', return_value=card), patch.object(self.peer, 'receive') as post:
            self.assertEqual(self.client.execute(ACTION, 'k')['status'], 'failed')
            post.assert_not_called()

    def test_bypass_sender(self):
        for change in [dict(kind='shell'), dict(target='other'), dict(url='http://127.0.0.1'),
                       dict(admin=True), dict(text='  '), dict(text='a'*2001), dict(text=123)]:
            action = dict(ACTION, **change)
            self.assertEqual(self.client.execute(action, 'k')['status'], 'failed')
            with self.assertRaises(ValueError):
                self.client._exchange(ex._encode(ex._request('a'*64, action)))
        self.assertFalse(self.notes())

    def test_receiver_replay_and_extra_parameters(self):
        rpc = ex._request('a'*64, ACTION)
        self.client._exchange(ex._encode(rpc))
        with self.assertRaises(ValueError):
            self.client._exchange(ex._encode(rpc))
        rpc = ex._request('b'*64, ACTION)
        rpc['params']['tenant'] = 'other'
        with self.assertRaises(ValueError):
            self.client._exchange(ex._encode(rpc))
        self.assertEqual(self.notes(), [(ACTION['text'],)])

    def test_untrusted_reply(self):
        original = self.peer.receive
        for field in ['id', 'contextId', 'artifacts', 'status']:
            def corrupt(request):
                reply = original(request)
                reply['result']['task'][field] = None
                return reply
            with patch.object(self.peer, 'receive', side_effect=corrupt) as post:
                for _ in range(2):
                    self.assertEqual(self.client.execute(ACTION, field), {'status': 'unknown', 'result': None})
                self.assertEqual(post.call_count, 1)
    def test_no_authorization(self):
        with closing(http.client.HTTPConnection('127.0.0.1', self.peer.server_port, timeout=1)) as conn:
            conn.request('POST', '/', ex._encode(ex._request('a'*64, ACTION)),
                         {'Content-Type': 'application/json'})
            with conn.getresponse() as response:
                self.assertEqual(response.status, 400)
        self.assertFalse(self.notes())

    def test_incomplete_claim_blocks_send(self):
        (self.root / ('claim-' + hashlib.sha256(b'key').hexdigest())).touch()
        with patch.object(self.peer, 'receive') as post:
            self.assertEqual(self.client.execute(ACTION, 'key')['status'], 'unknown')
            post.assert_not_called()

    def test_wire_format(self):
        with patch.object(self.peer, 'receive', wraps=self.peer.receive) as post:
            self.client.execute(ACTION, 'wire')
        rpc, = post.call_args.args
        self.assertEqual(rpc['jsonrpc'], '2.0')
        self.assertEqual(rpc['method'], 'SendMessage')
        msg = rpc['params']['message']
        self.assertEqual(msg['role'], 'ROLE_USER')
        self.assertEqual(msg['messageId'], hashlib.sha256(b'wire').hexdigest())
        self.assertEqual(msg['contextId'], msg['messageId'])
        part, = msg['parts']
        self.assertEqual(part['mediaType'], 'text/plain')
        self.assertEqual(json.loads(part['text']), ACTION)
