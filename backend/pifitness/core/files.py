"""File-system helpers for local artifact storage.

No database or domain dependency — ``core/`` leaf module.
"""

import os
from pathlib import Path
from typing import Union


def _storage_root() -> Path:
    """Return the configured LOCAL_STORAGE_PATH root, or the repo-local fallback."""
    env_path = os.getenv("LOCAL_STORAGE_PATH")
    if env_path:
        return Path(env_path)
    return Path(__file__).resolve().parent.parent.parent / "local_storage"


def save_artifact(subdir=None, filename=None, content=None, extension=None):
    # saves the specified file locally

    # Ensure directory exists
    storage_root = _storage_root()
    target_dir = storage_root / subdir if subdir else storage_root
    target_dir.mkdir(parents=True, exist_ok=True)

    # Create filename
    file_path = target_dir / f"{filename}.{extension}"

    # Write file
    write_mode = "wb" if isinstance(content, bytes) else "w"
    with open(file_path, write_mode, encoding=None if write_mode == "wb" else "utf-8") as f:
        f.write(content)

    return file_path


def album_art_path():
    """Return the album art directory under LOCAL_STORAGE_PATH, creating it if needed."""
    storage_root = _storage_root() / "album_art"
    storage_root.mkdir(parents=True, exist_ok=True)
    return storage_root


def body_photo_path():
    """Return the body photos directory under LOCAL_STORAGE_PATH, creating it if needed."""
    storage_root = _storage_root() / "body_photos"
    storage_root.mkdir(parents=True, exist_ok=True)
    return storage_root
