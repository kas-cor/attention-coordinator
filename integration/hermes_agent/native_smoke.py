import os, json, runpy
from pathlib import Path
home = Path(os.environ['HERMES_HOME'])
if str(home) != '/tmp/.hermes' or home.exists() or not __debug__:
    raise SystemExit('requires fresh sandbox tmpfs')
os.environ['HERMES_PROFILE_NAME']='test'
root = home/'attention-sandbox'
root.mkdir(parents=True)
(home/'config.yaml').write_text(json.dumps({'plugins':{'entries':{'attention-coordinator':{'settings':{'native':{'gate':'enabled','profile':'test','job_id':'hourly','run_id':'r','telegram_owner':'77'}}}}}}))
from hermes_cli.plugins import PluginContext,PluginManager,PluginManifest
from tools.registry import registry
from cron.execution_identity import enter_cron_execution,exit_cron_execution
from cron.blueprint_catalog import fill_blueprint
from test_resume_collected_cli import collected
store,_,_,data=collected.__wrapped__(root)
m=PluginManager(owner_home=home)
ctx=PluginContext(PluginManifest(name='attention-coordinator',key='attention-coordinator'), m)
plugin=Path(__file__).resolve().parents[2]
a=runpy.run_path(str(plugin/'__init__.py'))['register'](ctx)
assert a is not None
from test_native_telegram import Transport, NS, Platform, weakref
from test_coordinator import plan
transport=Transport()
a._factory._telegram._adapter=transport
b=fill_blueprint(next(iter(m._automation_blueprints.values())),{})
assert b['schedule']=='0 * * * *' and b['deliver']=='local'
entry=registry.get_entry('attention_run')
assert registry.get_definitions({'attention_run'})[0]['function']['parameters']['properties']['op']
assert entry.schema['parameters']['properties']['op']
job=dict(id='hourly',name='hourly',deliver='local')
token=enter_cron_execution(job,'fire1',dict(source='builtin',scheduled_instant='2026-12-27T10:00:00Z'))
try:
    print(ctx.current_cron_execution(),ctx.cron_delivery_platforms())
    result=json.loads(registry.dispatch('attention_run', {'op':'inspect'}))
    print(result['status'])
    assert result['status']=='ready'
finally:
    exit_cron_execution(token)

def fire(op, **kw):
    token=enter_cron_execution(job,op,dict(source='builtin',scheduled_instant='2026-12-27T11:00:00Z'))
    try:
        return json.loads(registry.dispatch('attention_run', dict(op=op, **kw)))['status']
    finally:
        exit_cron_execution(token)
assert fire('submit', **plan())=='waiting_reply'
assert a._factory.selected == 'telegram'
assert len(transport.calls)==1 and not (root/'sandbox.sqlite').exists()
text=transport.calls[0][2].split('Reply exactly: ')[-1]
source=NS(platform=Platform.TELEGRAM,chat_id='77',user_id='77',message_id='42',thread_id=None,profile='test',is_bot=False,_transport_adapter_ref=weakref.ref(transport))
parent=NS(chat=NS(id=77),message_id=41,from_user=NS(id=53,is_bot=True),sender_chat=None)
raw=NS(message_id=42,chat=NS(id=77),from_user=NS(id=77,is_bot=False),sender_chat=None,reply_to_message=parent,text=text,forward_origin=None,edit_date=None)
event=NS(message_id='42',source=source,raw_message=raw,text=text,reply_to_message_id='41',internal=False)
snapshot=dict(platform='telegram',chat_id='77',user_id='77',message_id='42',profile='test',thread_id=None)
m.invoke_hook('pre_gateway_dispatch',event=event,gateway=None,session_key='k')
assert {'action':'handled'} in m.invoke_hook('post_gateway_admission',source=snapshot,platform='telegram',message_id='42',text=text,session_key='k')
assert fire('inspect')=='committed' and fire('inspect')=='committed'
import sqlite3
with sqlite3.connect(root/'sandbox.sqlite') as db:
    assert db.execute('select text from notes').fetchall()==[('test',)]
assert store.get_checkpoint('hour')==120 and len(transport.calls)==1
print('PASS approval: one send, one sandbox note, replay unchanged')