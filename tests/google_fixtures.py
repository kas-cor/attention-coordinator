import json
from unittest.mock import patch


def gmail_responses(email, responses):
    rows = iter(responses)

    def read(app, tool, args, **kwargs):
        if tool == 'GMAIL_GET_PROFILE':
            data = {'emailAddress': email}
        else:
            response = next(rows)
            if response.returncode:
                raise RuntimeError('connector failed')
            data = json.loads(response.stdout)
        return dict(connector=app, tool=tool, data=dict(successful=True, data=data))

    import sys
    from types import SimpleNamespace
    return patch.dict(sys.modules, {'tools.connectors.read': SimpleNamespace(read_connector=read)})
