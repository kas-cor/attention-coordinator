#!/usr/bin/env python3
"""Cron trigger for attention-coordinator.
Emits JSON command to stdout for delivery via bot-chat channel.
"""
import json
import time
import uuid
from datetime import datetime, timezone

def main():
    trigger_id = f"cron-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:8]}"
    cutoff_at = int(time.time())

    command = {
        "action": "run_cycle",
        "trigger_id": trigger_id,
        "skill": "attention-coordinator",
        "cutoff_at": cutoff_at,
    }

    print(json.dumps(command, ensure_ascii=False))

if __name__ == "__main__":
    main()
