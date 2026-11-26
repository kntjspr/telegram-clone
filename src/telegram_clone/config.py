"""Application settings persisted in settings.json beside the source files."""

import json
import os
import tempfile
from pathlib import Path

BASE_DIR = Path(__file__).parent
SETTINGS_FILE = BASE_DIR / "settings.json"

DEFAULTS = {
    "api_id": 0,
    "api_hash": "",
    "phone": "",
    "source_channel": "",
    "dest_channel": "",
    "tracker_backend": "json",
    "sqlite_db": str(BASE_DIR / "clone_tracker.db"),
    "supabase_url": "",
    "supabase_key": "",
    "notify_on_error": True,
    "notify_on_complete": True,
    "fast_telethon_threads": "",
}


def load_settings() -> dict:
    try:
        with SETTINGS_FILE.open(encoding="utf-8") as f:
            saved = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        saved = {}
    return {**DEFAULTS, **{k: v for k, v in saved.items() if k in DEFAULTS}}


def save_settings(settings: dict) -> None:
    values = {**DEFAULTS, **{k: v for k, v in settings.items() if k in DEFAULTS}}
    SETTINGS_FILE.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=SETTINGS_FILE.parent, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(values, f, indent=2)
            f.write("\n")
        os.chmod(tmp_name, 0o600)
        os.replace(tmp_name, SETTINGS_FILE)
    finally:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)


_settings = load_settings()


def apply_settings(settings: dict) -> None:
    global API_ID, API_HASH, PHONE, SOURCE_CHANNEL, DEST_CHANNEL
    global TRACKER_BACKEND, SQLITE_DB, SUPABASE_URL, SUPABASE_KEY
    global NOTIFY_ON_ERROR, NOTIFY_ON_COMPLETE, FAST_TELETHON_THREADS
    _settings.update(settings)
    API_ID = int(_settings["api_id"] or 0)
    API_HASH = str(_settings["api_hash"] or "")
    PHONE = str(_settings["phone"] or "")
    SOURCE_CHANNEL = str(_settings["source_channel"] or "")
    DEST_CHANNEL = str(_settings["dest_channel"] or "")
    TRACKER_BACKEND = str(_settings["tracker_backend"] or "json").lower()
    SQLITE_DB = str(_settings["sqlite_db"] or DEFAULTS["sqlite_db"])
    SUPABASE_URL = str(_settings["supabase_url"] or "")
    SUPABASE_KEY = str(_settings["supabase_key"] or "")
    NOTIFY_ON_ERROR = bool(_settings["notify_on_error"])
    NOTIFY_ON_COMPLETE = bool(_settings["notify_on_complete"])
    FAST_TELETHON_THREADS = str(_settings["fast_telethon_threads"] or "")


def public_settings() -> dict:
    values = dict(_settings)
    values["api_hash_set"] = bool(values["api_hash"])
    values["api_hash"] = ""
    values["supabase_key_set"] = bool(values["supabase_key"])
    values["supabase_key"] = ""
    return values


apply_settings(_settings)

SESSION_FILE = str(BASE_DIR / "rogue_helix")
TRACKER_FILE = str(BASE_DIR / "clone_tracker.json")
DOWNLOAD_DIR = str(BASE_DIR / "downloads")
WEB_HOST = "0.0.0.0"
WEB_PORT = 5000
