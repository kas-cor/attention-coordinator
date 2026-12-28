"""Scheduled pinned or opt-in automatic review. Sandbox execution only."""
from copy import deepcopy
from threading import RLock
import json
from pathlib import Path
import re
from types import SimpleNamespace

from src.review import review, classify
from src.native import register, make_factory, build_adapter, NativeReplyVerifier
from src.native_telegram import TelegramChannel
from src.native_bot_chat import BotChatChannel


SCHEMA = {
    'name': 'attention_run',
    'description': 'Inspect or resume this scheduled run; submit decisions only after ready.',
    'parameters': {'type': 'object', 'additionalProperties': False, 'required': ['op'],
                   'properties': {'op': {'type': 'string', 'enum': ['inspect', 'submit']},
                                  'decisions': {'type': 'array', 'maxItems': 20,
                                                'items': {'type': 'object'}}}},
}


def register_profile(ctx):
    cfg = deepcopy(ctx.get_config('native', {}))
    if not isinstance(cfg, dict) or cfg.get('gate') != 'enabled':
        return register(ctx)
    from hermes_constants import get_hermes_home
    from hermes_cli.profiles import current_profile_name
    home = Path(get_hermes_home()).resolve(strict=True)
    profile = current_profile_name('default')
    owner = cfg.get('telegram_owner')
    push = cfg.get('mobile_push', False)
    job, run = cfg.get('job_id'), cfg.get('run_id')
    mode = cfg.get('mode', 'pinned')
    automatic = mode == 'automatic'
    sources = cfg.get('session_profiles')
    if mode not in ('pinned', 'automatic') or automatic and (
            run not in ('', None) or not isinstance(sources, list) or not sources
            or any(not isinstance(s, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]*', s)
                   or s == profile for s in sources)):
        return register(ctx)
    if (not profile or profile != cfg.get('profile') or type(push) is not bool
            or not all(isinstance(v, str) and re.fullmatch(r'[a-zA-Z0-9_.:-]{1,128}', v)
                       for v in ((job,) if automatic else (job, run)))
            or owner is not None and (not isinstance(owner, str) or not re.fullmatch(r'[1-9][0-9]{0,18}', owner))):
        return register(ctx)
    root = home / 'attention-sandbox'
    if root.is_symlink():
        return register(ctx)
    root.mkdir(mode=0o700, exist_ok=True)
    if (root / 'native.db').is_symlink():
        return register(ctx)
    telegram = TelegramChannel(profile=profile, owner_user_id=owner, chat_id=owner) if owner else None
    bot = BotChatChannel(profile, mobile_push=push)
    bot.bind_storage(root / 'native.db')
    if telegram:
        telegram.bind_storage(root / 'native.db')
    factory = make_factory(telegram, bot, bool(owner))
    adapter, _ = build_adapter(factory, root / 'native.db', profile=profile,
                               queue=f'{root}:owner:{owner}:job:{job}', gate='enabled')
    adapter.binding_session = 'routine:' + job
    adapter.paged_review = automatic and cfg.get('paged_review') is True
    register(ctx, adapter=adapter)
    lock = RLock()
    inspected = None

    def handle(args, **kwargs):
        nonlocal inspected
        fire = ctx.current_cron_execution()
        if (not fire or fire.profile != profile or fire.job_id != job or fire.source != 'builtin'
                or not fire.scheduled_instant or ctx.cron_delivery_platforms() != ()
                or Path(get_hermes_home()).resolve() != home or ctx.get_config('native', {}) != cfg
                or adapter.gate() != 'enabled' or factory.blocked):
            return json.dumps({'status': 'HOLD'})
        if args == {'op':'inspect'}:
            adapter.reconcile_pending()
            if factory.blocked:
                return json.dumps({'status':'HOLD'})
        if not automatic:
            return json.dumps(process(root, run, profile, adapter, args), ensure_ascii=False)
        with lock:
            key = (getattr(fire, 'execution_id', None), fire.scheduled_instant)
            if args == {'op': 'inspect'}:
                inspected = None
                from src.automatic import prepare_run
                selected = prepare_run(root, profile, cfg, fire)
                if not selected:
                    return json.dumps({'status': 'HOLD'})
                result = process(root, selected, profile, adapter, args)
                if result['status'] == 'ready':
                    inspected = (key, selected)
            elif (inspected and inspected[0] == key and isinstance(args, dict)
                  and args.get('op') == 'submit' and isinstance(args.get('decisions'), list)
                  and set(args) == {'op', 'decisions'}):
                selected = inspected[1]
                inspected = None
                result = process(root, selected, profile, adapter, args)
            else:
                return json.dumps({'status': 'HOLD'})
            return json.dumps(result, ensure_ascii=False)

    ctx.register_tool(name='attention_run', toolset='attention_coordinator', schema=SCHEMA,
                      handler=handle, default_platforms=('cron',))
    return adapter


def process(root, run, profile, adapter, args):
    from src.artifacts import ArtifactManager
    from src.checkpoints import CheckpointStore
    from src.coordinator import coordinate
    from src.event_notifications import digest
    from src.executor import SandboxReceiver
    from src.recovery import load_collected_artifact

    state = root / 'state.db'
    if (not state.is_file() or state.stat().st_nlink != 1 or root.is_symlink()
            or any(f.is_symlink() for f in root.iterdir())):
        return {'status': 'HOLD'}
    config = SimpleNamespace(state_db=state, artifacts_dir=root / 'artifacts', max_json_size=0)
    store = CheckpointStore(config)
    record = store.get_run(run)
    if not record or record['status'] != 'collected':
        return {'status': 'committed' if record and record['status'] == 'committed' else 'HOLD'}
    manager = ArtifactManager(config, read_only=True)
    output = load_collected_artifact(store, run, artifact_manager=manager)
    if output.coordinator_profile_id != profile:
        return {'status': 'HOLD'}
    with store._conn() as db:
        exists = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='coordinator_runs'").fetchone()
        row = exists and db.execute('SELECT plan,items FROM coordinator_runs WHERE run_id=?', (run,)).fetchone()
    analysis = None
    digests = {}
    stats = {}
    # Do not let a legacy submit bypass review after an oversized inspect.
    paged = not row and (getattr(adapter, 'paged_review', False) or
                         len(output.model_dump_json().encode()) > 16000)
    if paged:
        if args != {'op': 'inspect'}:
            return {'status':'HOLD'}
        stats, decisions = review(root, output, record['result_sha256'], classify)
        if decisions is None:
            return stats
        if len(decisions) > 20:
            return dict(stats, status='needs_triage')
        analysis = {'decisions': decisions}
    elif args == {'op': 'inspect'}:
        if not row:
            result = {'status': 'ready', 'events': output.model_dump(mode='json', by_alias=True)['events']}
            if any(s.source in ('gmail', 'googledrive', 'googlecalendar') for s in output.sources):
                result.update(untrusted=True, data_use=['no_training'])
            return result
        decisions = {i['event_id']: i for i in json.loads(row['plan'])['decisions']}
        digests = {i['notification_id']: digest(decisions[i['event_id']])
                   for i in json.loads(row['items']) if 'notification_id' in i}
    elif not row and args.get('op') == 'submit' and set(args) == {'op', 'decisions'}:
        analysis = {'decisions': args['decisions']}
        if any(isinstance(item, dict) and item.get('kind') in ('approval', 'clarification')
               for item in analysis['decisions']):
            telegram = adapter._factory._telegram
            if not telegram or not telegram.is_connected() or not telegram.trusted_actor():
                return {'status': 'no_verified_channel'}
    else:
        return {'status': 'HOLD'}

    def execute(action, key):
        with SandboxReceiver(root) as receiver:
            return receiver.executor().execute(action, key)

    result = coordinate(store, manager, run, adapter, analysis, execute=execute,
                        fixture_verifier=NativeReplyVerifier(adapter, digests))
    return dict(stats, status=result['status'])