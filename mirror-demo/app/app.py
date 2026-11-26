"""Flask 入口：镜像卷掉盘在线补写 + 在线备份演练网页。"""

from __future__ import annotations

import os

from flask import Flask, jsonify, render_template, request, send_file

from storage import MirrorError, MirrorVolume

DATA_DIR = os.environ.get("DATA_DIR", "/data")

app = Flask(__name__)
volume = MirrorVolume(DATA_DIR)


@app.errorhandler(MirrorError)
def handle_mirror_error(err: MirrorError):
    return jsonify({"error": str(err)}), 400


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/api/state")
def get_state():
    return jsonify(volume.state())


@app.post("/api/write")
def write_block():
    payload = request.get_json(silent=True) or {}
    index = payload.get("index")
    data = payload.get("data", "")
    return jsonify(volume.write_primary(_as_int(index), data))


@app.post("/api/read")
def read_block():
    payload = request.get_json(silent=True) or {}
    index = payload.get("index")
    target = payload.get("target", "primary")
    return jsonify(volume.read_block(_as_int(index), target))


@app.post("/api/disconnect")
def disconnect():
    return jsonify(volume.disconnect_secondary())


@app.post("/api/reconnect")
def reconnect():
    return jsonify(volume.reconnect_secondary())


@app.post("/api/delay")
def set_delay():
    payload = request.get_json(silent=True) or {}
    return jsonify(volume.set_delay(_as_int(payload.get("delay_ms"))))


@app.post("/api/reset")
def reset():
    return jsonify(volume.reset())


# ---------------- 在线备份 ----------------

def _pick(payload: dict, *names: str):
    """从请求体里按多个候选字段名取值（None 视为未提供）。"""
    for name in names:
        if name in payload and payload[name] is not None:
            return payload[name]
    return None


def _opt_int(value):
    if value is None:
        return None
    return _as_int(value)


@app.post("/api/backup/start")
@app.post("/api/backup")
@app.post("/api/backups/start")
@app.post("/api/backups")
def backup_start():
    payload = request.get_json(silent=True) or {}
    delay_ms = _opt_int(_pick(
        payload, "delay_ms", "export_delay_ms", "backup_delay_ms",
        "per_block_delay_ms", "block_delay_ms", "export_delay", "delay",
    ))
    staging_limit = _opt_int(_pick(
        payload, "staging_limit", "staged_limit", "max_staged_blocks",
        "staging_blocks_limit", "old_block_staging_limit", "old_block_limit",
        "max_old_blocks", "old_blocks_limit", "staging_capacity",
        "max_staging", "limit",
    ))
    return jsonify(volume.start_backup(delay_ms, staging_limit))


@app.post("/api/backup/config")
@app.post("/api/backup/settings")
def backup_config():
    payload = request.get_json(silent=True) or {}
    delay_ms = _opt_int(_pick(
        payload, "delay_ms", "export_delay_ms", "backup_delay_ms", "delay",
    ))
    staging_limit = _opt_int(_pick(
        payload, "staging_limit", "staged_limit", "max_staged_blocks",
        "staging_blocks_limit", "old_blocks_limit", "limit",
    ))
    return jsonify(volume.set_backup_config(delay_ms, staging_limit))


@app.post("/api/backup/abort")
@app.post("/api/backup/stop")
@app.post("/api/backup/cancel")
def backup_abort():
    payload = request.get_json(silent=True) or {}
    reason = None
    if isinstance(payload, dict):
        reason = payload.get("reason")
    return jsonify(volume.abort_backup(reason or "值班员手动中止了本轮在线备份"))


@app.get("/api/backup/status")
@app.get("/api/backup")
def backup_status():
    return jsonify(volume.backup_state())


@app.get("/api/backup/progress")
def backup_progress():
    return jsonify(volume.state()["backup_progress"])


@app.get("/api/backup/download")
@app.get("/api/backup/file")
@app.get("/api/backup/image")
@app.get("/api/image/download")
@app.get("/api/mirror/download")
@app.get("/api/download")
@app.get("/download")
def backup_download():
    # 始终发布“最近一次整卷成功的备份”；从未备份时是初始主盘基线镜像
    return send_file(
        volume.image_path,
        mimetype="application/octet-stream",
        as_attachment=True,
        download_name="mirror-image.img",
    )


def _as_int(value) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        raise MirrorError("参数必须是整数")


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
