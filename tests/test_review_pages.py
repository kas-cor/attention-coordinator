import hashlib
import json
import sqlite3

from test_resume_collected_cli import collected
from test_native_runtime import register


def large(root):
    path = root/'artifacts/result.json'
    obj = json.loads(path.read_text())
    first = obj['events'][0]
    obj['events'] = [dict(first, id=f'gmail:fixture@example.test:msg-{i}',
                          references={'message_id':str(i)}, content='ю'*2000 + str(i)) for i in range(304)]
    obj['windows']['hour']['event_ids'] = [e['id'] for e in obj['events']]
    obj['sources'][0]['event_count'] = 304
    path.write_text(json.dumps(obj))
    sha = hashlib.sha256(path.read_bytes()).hexdigest()
    with sqlite3.connect(root/'state.db') as db:
        db.execute('update runs set result_sha256=?',(sha,))
    return sha


def test_large_review(tmp_path, monkeypatch, collected):
    ctx = register(tmp_path, monkeypatch, telegram_owner=None)
    sha = large(tmp_path/'attention-sandbox')
    tool = ctx.tool['handler']
    seen = []
    def ask(payload):
        assert len(payload.encode()) <= 48000
        ids = [item['key'] for item in json.loads(payload)]
        seen.append(ids)
        return {k: None for k in (ids[:-1] if len(seen)==2 else ids)}
    import src.native.runtime as runtime
    monkeypatch.setattr(runtime, 'classify', ask, raising=False)
    result = json.loads(tool({'op':'inspect'}))
    assert result['status'] == 'incomplete'
    assert len(seen)==2
    assert json.loads(tool({'op':'submit','decisions':[]}))['status']=='HOLD'
    root = tmp_path/'attention-sandbox'
    with sqlite3.connect(root/'state.db') as db:
        assert db.execute('select ts from checkpoints').fetchone()==(60,)
    for _ in range(12):
        result = json.loads(tool({'op':'inspect'}))
        if result['status']=='committed': break
    assert result['status']=='committed'
    assert seen[1]==seen[2] and sum(map(len,seen))-len(seen[1])==304
    with sqlite3.connect(root/'state.db') as db:
        assert db.execute('select ts from checkpoints').fetchone()==(120,)
    from src.review import recover
    import pytest
    with pytest.raises(ValueError): recover(root,'test','r','0'*64,ask)
    assert recover(root,'test','r',sha,ask)['reviewed']==304
    from src.review import progress
    assert progress(root)['review'][0][-1]==304


def test_paged_small(tmp_path, monkeypatch, collected):
    ctx = register(tmp_path,monkeypatch,telegram_owner=None)
    ctx.native_adapter.paged_review = True
    import src.native.runtime as runtime
    monkeypatch.setattr(runtime,'classify', lambda p: {})
    assert json.loads(ctx.tool['handler']({'op':'inspect'}))['status']=='incomplete'
    monkeypatch.setattr(runtime,'classify',lambda p:{item['key']:None for item in json.loads(p)})
    assert json.loads(ctx.tool['handler']({'op':'inspect'}))['status']=='committed'

def test_outbox_requires_durable_binding(tmp_path, monkeypatch, collected):
    from src.native_bot_chat import BotChatChannel
    from test_coordinator import plan
    from src.event_notifications import digest
    ctx = register(tmp_path, monkeypatch, telegram_owner=None)
    bot = ctx.native_adapter._factory._bot_chat
    sent = []
    async def send(text,request_id):
        key = hashlib.sha256(('test|'+request_id).encode()).hexdigest()
        sent.append(request_id)
        return dict(status='queued',chat_id='session',message_id='bot:'+key)
    bot.send = send
    bot.status = lambda _: None
    tool = ctx.tool['handler']
    assert json.loads(tool(dict(op='submit', **plan('important_update'))))['status']=='pending'
    with ctx.native_adapter._connect() as db:
        db.execute("insert into bot_pending select 'test',notification_id,?,body,chat_id,'admission' from native_delivery",(str(tmp_path),))
    assert json.loads(tool({'op':'inspect'}))['status']=='committed'
    assert len(sent)==1 and ctx.native_adapter.status(sent[0])['status']=='pending'
    bot.status = lambda _: dict(status='delivered',chat_id='session',message_id='bot:'+hashlib.sha256(('test|'+sent[0]).encode()).hexdigest())
    ctx.native_adapter.reconcile_pending()
    assert ctx.native_adapter.status(sent[0])['status']=='delivered'

def test_filter_only_scheduler_prompt():
    from types import SimpleNamespace as NS
    from src.review import pages
    base = dict(source='hermes_sessions',profile_id='lab',actor='user',title='request',
                occurred_at='now',content='[IMPORTANT: You are running as a scheduled cron job. Do X]')
    events = [NS(id=k,session_type=k,**base) for k in ('cron','webhook')]
    assert len(list(pages(events,False))[0])==1
    assert len(list(pages(events,True))[0])==2


def test_retry_incomplete_without_repeating_valid_pages(monkeypatch):
    import src.review as review
    calls = []
    def provider(payload):
        calls.append(payload)
        return {} if len(calls)==1 else {'a':None}
    monkeypatch.setattr(review,'_request',provider,raising=False)
    assert hasattr(review,'_request')
    assert review.classify('[{"key":"a"}]')=={'a':None}
    assert len(calls)==2
