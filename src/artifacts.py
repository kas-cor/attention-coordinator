"""Large payload artifact handling."""
import json
import hashlib
import os
import stat
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.config import CollectorConfig
from src.schema import CollectorOutput


def atomic_write_text(path: Path, text: str, *, exclusive: bool = False) -> None:
    """Publish a fully flushed file in the destination directory."""
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        if exclusive:
            os.link(temporary, path)
        else:
            os.replace(temporary, path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


class ArtifactManager:
    """Manages large JSON artifacts."""

    def __init__(self, config: CollectorConfig, *, read_only: bool = False):
        self.config = config
        self.artifacts_dir = config.artifacts_dir
        if not read_only:
            self.artifacts_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
            if self.artifacts_dir.is_symlink():
                raise ValueError("artifact directory must not be a symlink")
            os.chmod(self.artifacts_dir, 0o700)
        self.max_inline_size = config.max_json_size

    def maybe_store_artifact(self, output: CollectorOutput) -> tuple[CollectorOutput, str | None]:
        """
        If output exceeds max_inline_size, write to artifact file and return manifest.
        Returns (possibly_modified_output, artifact_path_or_none).
        """
        size = output.size_bytes()
        # Generate artifact path
        run_id = hashlib.sha256(output.run_id.encode()).hexdigest()
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        artifact_name = f"run-{run_id}-{timestamp}-{uuid.uuid4().hex}.json"
        artifact_path = self.artifacts_dir / artifact_name

        # Write full JSON
        atomic_write_text(artifact_path, output.to_json(indent=2), exclusive=True)

        if size <= self.max_inline_size:
            return output, str(artifact_path)

        # Create manifest output (truncated events, keep structure)
        manifest = output.model_copy(deep=True)
        manifest.events = []  # Remove events
        manifest.windows = {
            k: v.model_copy(update={"event_ids": []}) for k, v in output.windows.items()
        }
        # Add artifact reference
        manifest_json = manifest.to_json()
        # We can't add extra fields to the model, so we rely on the skill to check for artifact_path
        # Instead, return the path separately

        return manifest, str(artifact_path)

    def load_artifact(self, artifact_path: str) -> CollectorOutput:
        """Load full output from artifact file."""
        return CollectorOutput.validate_json(self.read_artifact_bytes(artifact_path))

    def read_artifact_bytes(self, artifact_path: str) -> bytes:
        """Read a confined regular file without following links."""
        path = Path(artifact_path)
        root = self.artifacts_dir.absolute()
        if '..' in path.parts or '..' in root.parts or path.absolute().parent != root:
            raise ValueError("artifact path outside artifact directory")
        directory = os.open(root.anchor, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            for component in root.parts[1:]:
                next_dir = os.open(component, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
                os.close(directory)
                directory = next_dir
            fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
            with os.fdopen(fd, "rb") as stream:
                info = os.fstat(stream.fileno())
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise ValueError("artifact must be an unlinked regular file")
                return stream.read()
        finally:
            os.close(directory)

    def list_artifacts(self, run_id: str | None = None) -> list[Path]:
        """List artifact files, optionally filtered by run_id."""
        digest = hashlib.sha256(run_id.encode()).hexdigest() if run_id else None
        pattern = f"run-{digest}-*.json" if digest else "run-*.json"
        return sorted(self.artifacts_dir.glob(pattern))

    def cleanup_old(self, max_age_days: int = 30) -> int:
        """Remove artifacts older than max_age_days. Returns count removed."""
        import time
        now = time.time()
        cutoff = now - (max_age_days * 86400)
        removed = 0
        for artifact in self.artifacts_dir.glob("run-*.json"):
            if artifact.stat().st_mtime < cutoff:
                artifact.unlink()
                removed += 1
        return removed