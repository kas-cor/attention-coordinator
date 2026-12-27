import sys
from types import SimpleNamespace as NS

import pytest
from test_routing import Context
from src.native.cli import register_cli


def test_setup_twice_is_safe(tmp_path, monkeypatch):
    monkeypatch.setitem(sys.modules, 'hermes_constants', NS(get_hermes_home=lambda: tmp_path))
    monkeypatch.setitem(sys.modules, 'hermes_cli.profiles', NS(current_profile_name=lambda default: 'lab'))
    ctx = Context()
    jobs = []
    def create(**kw):
        jobs.append(dict(kw, id='job1', state='paused'))
        return jobs[0]
    ctx.cron = NS(list_jobs=lambda:jobs, create=create)
    ctx.set_config = ctx.config.__setitem__
    ctx.current_cron_execution = lambda: None
    register_cli(ctx)
    assert 'setup' in ctx.parser._actions[-1].choices
    assert ctx.cli('setup') == 0
    cfg = ctx.config['native']
    assert cfg['gate']=='hold' and cfg['job_id']=='job1' and cfg['profile']=='lab'
    assert not cfg['mobile_push'] and not cfg['run_id']
    assert jobs[0]['paused'] and jobs[0]['deliver']=='local'
    assert jobs[0]['enabled_toolsets']==['attention_coordinator']
    assert jobs[0]['prompt']==ctx.blueprint['prompt_template']
    assert (tmp_path/'attention-sandbox/artifacts').is_dir()
    cfg['telegram_owner']='1234'
    assert ctx.cli('setup')==0 and len(jobs)==1 and ctx.config['native']['telegram_owner']=='1234'
    jobs.append(jobs[0])
    with pytest.raises(SystemExit):
        ctx.cli('setup')
