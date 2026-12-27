"""Narrow client for the supported Unified Notify enqueue/status CLI."""
import json
import os
import subprocess


class UnifiedNotifyAdapter:
    def __init__(self, command, home):
        if not command:
            raise ValueError('CLI command required')
        self.command = list(command)
        self.home = str(home)

    def correlation_identity(self):
        # Resolve through the same interpreter, environment and Unified Notify
        # implementation used by the CLI; never infer the shared root locally.
        if len(self.command) != 2:
            raise ValueError('unsupported CLI identity binding')
        script = """import json, pathlib, sys
sys.path.insert(0, str(pathlib.Path(sys.argv[1]).resolve().parent))
from compat import export
store = export('store', {})
home = store.settings.profile_home()
root = store.settings.shared_root(home)
print(json.dumps([store.current_profile(home, root), str((root / store.settings.DB_PATH).resolve())]))
"""
        env = os.environ.copy()
        env['HERMES_HOME'] = self.home
        proc = subprocess.run([self.command[0], '-c', script, self.command[1]],
                              text=True, capture_output=True, env=env, timeout=30, check=True)
        identity = json.loads(proc.stdout)
        if (not isinstance(identity, list) or len(identity) != 2
                or any(not isinstance(value, str) or not value for value in identity)):
            raise ValueError('invalid notification identity')
        return tuple(identity)

    def _call(self, args, payload=None):
        env = os.environ.copy()
        env['HERMES_HOME'] = self.home
        # Inherit an intentional originating session, never invent one.
        proc = subprocess.run(self.command + args, input=json.dumps(payload) if payload is not None else None,
                              text=True, capture_output=True, env=env, timeout=30, check=True)
        result = json.loads(proc.stdout)
        if not isinstance(result, list) or len(result) != 1 or not isinstance(result[0], dict):
            raise ValueError('unexpected Unified Notify response')
        return result[0]

    def enqueue(self, item):
        result = self._call(['enqueue', '--stdin'], item)
        if not isinstance(result.get('id'), str) or not result['id'] or not isinstance(result.get('status'), str) or type(result.get('inserted')) is not bool:
            raise ValueError('invalid enqueue response')
        return result

    def status(self, notification_id):
        if not isinstance(notification_id, str) or not notification_id:
            raise ValueError('notification ID required')
        result = self._call(['status', notification_id])
        if result.get('id') != notification_id or not isinstance(result.get('status'), str):
            raise ValueError('invalid status response')
        return result
