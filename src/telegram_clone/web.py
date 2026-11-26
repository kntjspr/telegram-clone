"""
flask web panel — browser-based gui for the channel cloner.
runs telethon in a background asyncio loop.
"""

import asyncio
import json
import logging
import signal
import threading
from queue import Queue, Empty

from flask import Flask, render_template, request, jsonify, Response

from telethon import TelegramClient
from telethon.errors import SessionPasswordNeededError
from telethon.tl.types import Channel

import config
from config import BASE_DIR, SESSION_FILE, WEB_HOST, WEB_PORT
from tracker import create_tracker
from cloner import clone_channel, _file_size_from_message, _media_type, _human_size

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(message)s",
    datefmt="%H:%M:%S",
)
logging.getLogger("telethon").setLevel(logging.WARNING)
log = logging.getLogger("web")

app = Flask(
    __name__,
    static_folder=str(BASE_DIR.parent.parent / "assets"),
    static_url_path="/assets",
    template_folder=str(BASE_DIR.parent.parent / "templates"),
)


# -- telethon client lifecycle --
_loop: asyncio.AbstractEventLoop = None
_client: TelegramClient = None
_thread: threading.Thread = None
_login_code_hash: str = None
_login_state: str = None

# -- clone job state --
_job_lock = threading.Lock()
_stop_event: asyncio.Event = None
_progress_queues: list[Queue] = []
_current_job = {"running": False, "stats": None, "last_stats": None}


def _run_async(coro):
    """schedule a coroutine on the telethon loop and wait for result."""
    return asyncio.run_coroutine_threadsafe(coro, _loop).result()


def _start_telethon():
    """boot the asyncio loop + telethon client in a daemon thread."""
    global _loop, _client, _thread, _login_code_hash, _login_state

    if _loop is None or _loop.is_closed():
        _loop = asyncio.new_event_loop()

        def _worker():
            asyncio.set_event_loop(_loop)
            _loop.run_forever()

        _thread = threading.Thread(target=_worker, daemon=True)
        _thread.start()

    _client = TelegramClient(SESSION_FILE, config.API_ID, config.API_HASH, loop=_loop)

    _run_async(_client.connect())
    if _run_async(_client.is_user_authorized()):
        me = _run_async(_client.get_me())
        _login_state = None
        _login_code_hash = None
        log.info("telethon connected as @%s", me.username or me.first_name)
    elif config.PHONE:
        sent = _run_async(_client.send_code_request(config.PHONE))
        _login_code_hash = sent.phone_code_hash
        _login_state = "code"
        log.info("Telegram login code sent")
    else:
        _login_state = "phone"
        log.info("phone number required to finish Telegram login")


async def _notify_self(text: str):
    """send a message to Saved Messages so the user knows what happened."""
    try:
        await _client.send_message("me", f"**[rogue-helix]** {text}")
    except Exception as e:
        log.error(f"failed to send self-notification: {e}")


def _broadcast_progress(stats: dict):
    """push progress update to all connected SSE clients."""
    _current_job["last_stats"] = stats
    for q in _progress_queues[:]:
        try:
            q.put_nowait(stats)
        except Exception:
            pass


# -- routes --

@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/status")
def api_status():
    if _client is None:
        return jsonify({"logged_in": False, "user": None, "job": _current_job,
                        "tracker": create_tracker().get_stats(),
                        "settings": config.public_settings(), "login_state": _login_state})
    try:
        me = _run_async(_client.get_me())
        logged_in = True
        user_info = {"name": me.first_name, "username": me.username}
    except Exception:
        logged_in = False
        user_info = None

    tracker = create_tracker()
    return jsonify({
        "logged_in": logged_in,
        "user": user_info,
        "job": _current_job,
        "tracker": tracker.get_stats(),
        "settings": config.public_settings(),
        "login_state": _login_state,
    })


@app.route("/api/settings", methods=["GET", "POST"])
def api_settings():
    global _client, _login_state, _login_code_hash
    if request.method == "GET":
        return jsonify(config.public_settings())
    if _current_job["running"]:
        return jsonify({"error": "settings cannot be changed during a clone job"}), 409

    data = request.get_json(force=True)
    current = config.load_settings()
    values = {key: data[key] for key in config.DEFAULTS if key in data}
    for secret in ("api_hash", "supabase_key"):
        if not values.get(secret):
            values[secret] = current[secret]
    try:
        if str(values.get("api_id", current["api_id"])):
            values["api_id"] = int(values.get("api_id", current["api_id"]))
        if values.get("tracker_backend", current["tracker_backend"]) not in ("json", "sqlite", "supabase"):
            raise ValueError("tracker backend must be json, sqlite, or supabase")
        backend = values.get("tracker_backend", current["tracker_backend"])
        supabase_url = values.get("supabase_url", current["supabase_url"])
        supabase_key = values.get("supabase_key") or current["supabase_key"]
        if backend == "supabase" and (not supabase_url or not supabase_key):
            raise ValueError("Supabase URL and key are required for the Supabase tracker")
    except (TypeError, ValueError) as exc:
        return jsonify({"error": str(exc)}), 400

    merged = {**current, **values}
    config.save_settings(merged)
    config.apply_settings(merged)
    try:
        if _client is not None:
            _run_async(_client.disconnect())
            _client = None
        _login_state = None
        _login_code_hash = None
        if config.API_ID and config.API_HASH:
            _start_telethon()
        return jsonify({"message": "settings saved", "settings": config.public_settings(),
                        "logged_in": _client is not None and _login_state is None,
                        "login_state": _login_state})
    except Exception as exc:
        log.exception("failed to connect Telegram with saved settings")
        return jsonify({"error": f"settings saved, but Telegram connection failed: {exc}",
                        "settings": config.public_settings()}), 400


@app.route("/api/login", methods=["POST"])
def api_login():
    global _login_state, _login_code_hash
    if _client is None or _login_state is None:
        return jsonify({"error": "no Telegram login is waiting"}), 409
    data = request.get_json(force=True) or {}
    try:
        if _login_state == "code":
            code = str(data.get("code", "")).strip()
            if not code:
                return jsonify({"error": "enter the Telegram login code"}), 400
            try:
                _run_async(_client.sign_in(config.PHONE, code, phone_code_hash=_login_code_hash))
                _login_state = None
                _login_code_hash = None
            except SessionPasswordNeededError:
                _login_state = "password"
        elif _login_state == "password":
            password = str(data.get("password", ""))
            if not password:
                return jsonify({"error": "enter your Telegram 2-step verification password"}), 400
            _run_async(_client.sign_in(password=password))
            _login_state = None
            _login_code_hash = None
        return jsonify({"logged_in": _login_state is None, "login_state": _login_state})
    except Exception as exc:
        return jsonify({"error": str(exc), "login_state": _login_state}), 400


@app.route("/api/channels")
def api_channels():
    if _client is None:
        return jsonify({"error": "configure Telegram credentials in Settings first"}), 503
    async def _fetch():
        channels = []
        async for dialog in _client.iter_dialogs():
            if isinstance(dialog.entity, Channel):
                channels.append({
                    "id": dialog.entity.id,
                    "title": dialog.name,
                    "members": dialog.entity.participants_count,
                    "username": getattr(dialog.entity, "username", None),
                })
        return channels

    try:
        channels = _run_async(_fetch())
        saved = config.load_settings()
        return jsonify({"channels": channels,
                        "source": saved.get("source_channel", ""),
                        "dest": saved.get("dest_channel", "")})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/channel/size")
def api_channel_size():
    channel_id = request.args.get("channel_id")
    if not channel_id:
        return jsonify({"error": "channel_id is required"}), 400

    try:
        cid = int(channel_id)
    except (ValueError, TypeError):
        cid = channel_id

    async def _estimate():
        entity = await _client.get_entity(cid)
        title = getattr(entity, "title", str(cid))

        breakdown = {}
        total_size = 0
        total_messages = 0

        async for msg in _client.iter_messages(entity):
            total_messages += 1
            mtype = _media_type(msg) or "text"

            if mtype not in breakdown:
                breakdown[mtype] = {"count": 0, "size": 0}
            breakdown[mtype]["count"] += 1

            if mtype != "text":
                fsize = _file_size_from_message(msg)
                breakdown[mtype]["size"] += fsize
                total_size += fsize

        for k, v in breakdown.items():
            if "size" in v:
                v["size_human"] = _human_size(v["size"])

        return {
            "channel_id": cid,
            "channel_title": title,
            "total_messages": total_messages,
            "total_media_size": total_size,
            "total_media_size_human": _human_size(total_size),
            "breakdown": breakdown,
        }

    try:
        result = _run_async(_estimate())
        return jsonify(result)
    except Exception as e:
        log.error(f"channel size estimation failed: {e}")
        return jsonify({"error": str(e)}), 500


@app.route("/api/clone/start", methods=["POST"])
def api_clone_start():
    global _stop_event

    with _job_lock:
        if _current_job["running"]:
            return jsonify({"error": "a clone job is already running"}), 409

        data = request.get_json(force=True)
        source = data.get("source")
        dest = data.get("dest")

        if not source or not dest:
            return jsonify({"error": "source and dest are required"}), 400

        if str(source) == str(dest):
            return jsonify({"error": "source and dest can't be the same"}), 400

        largest_first = bool(data.get("largest_first", False))

        saved = config.load_settings()
        saved["source_channel"] = str(source)
        saved["dest_channel"] = str(dest)
        config.save_settings(saved)
        config.apply_settings(saved)

        _current_job["running"] = True
        _current_job["stats"] = None
        _stop_event = asyncio.Event()

    def _run_clone():
        try:
            tracker = create_tracker()

            try:
                source_id = int(source)
            except (ValueError, TypeError):
                source_id = source
            try:
                dest_id = int(dest)
            except (ValueError, TypeError):
                dest_id = dest

            stats = _run_async(clone_channel(
                _client,
                source_id,
                dest_id,
                tracker,
                progress_callback=_broadcast_progress,
                stop_event=_stop_event,
                largest_first=largest_first,
            ))

            _current_job["stats"] = stats
            _broadcast_progress(stats)
            log.info(f"clone finished: {stats}")

            if config.NOTIFY_ON_COMPLETE:
                summary = (
                    f"clone finished\n"
                    f"cloned: {stats.get('cloned', 0)} | "
                    f"skipped: {stats.get('skipped', 0)} | "
                    f"failed: {stats.get('failed', 0)} / {stats.get('total', 0)}"
                )
                _run_async(_notify_self(summary))
        except Exception as e:
            error_stats = {"status": "error", "error": str(e)}
            _current_job["stats"] = error_stats
            _broadcast_progress(error_stats)
            log.error(f"clone error: {e}")

            if config.NOTIFY_ON_ERROR:
                _run_async(_notify_self(f"crashed: {e}"))
        finally:
            _current_job["running"] = False

    threading.Thread(target=_run_clone, daemon=True).start()
    return jsonify({"message": "clone started"})


@app.route("/api/clone/stop", methods=["POST"])
def api_clone_stop():
    if not _current_job["running"]:
        return jsonify({"error": "no job running"}), 404

    if _stop_event:
        _loop.call_soon_threadsafe(_stop_event.set)

    return jsonify({"message": "stop signal sent"})


@app.route("/api/clone/progress")
def api_clone_progress():
    """SSE endpoint — streams progress events to the browser."""
    q = Queue()
    _progress_queues.append(q)

    def stream():
        try:
            while True:
                try:
                    stats = q.get(timeout=30)
                    yield f"data: {json.dumps(stats)}\n\n"
                except Empty:
                    yield f"data: {json.dumps({'heartbeat': True})}\n\n"
        except GeneratorExit:
            pass
        finally:
            if q in _progress_queues:
                _progress_queues.remove(q)

    return Response(stream(), mimetype="text/event-stream")


# -- graceful shutdown --

def _shutdown_handler(signum, frame):
    sig_name = signal.Signals(signum).name
    log.info(f"got {sig_name}, shutting down gracefully...")

    if _current_job["running"] and _stop_event:
        _loop.call_soon_threadsafe(_stop_event.set)
        if config.NOTIFY_ON_ERROR:
            try:
                _run_async(_notify_self(f"shutdown triggered ({sig_name}), stopping current clone"))
            except Exception:
                pass

    raise KeyboardInterrupt


for _sig in (signal.SIGINT, signal.SIGTERM):
    signal.signal(_sig, _shutdown_handler)


# -- boot --

with app.app_context():
    if config.API_ID and config.API_HASH:
        _start_telethon()
    else:
        log.warning("API_ID/API_HASH not set — telethon won't connect")


if __name__ == "__main__":
    app.run(host=WEB_HOST, port=WEB_PORT, debug=False, threaded=True)
