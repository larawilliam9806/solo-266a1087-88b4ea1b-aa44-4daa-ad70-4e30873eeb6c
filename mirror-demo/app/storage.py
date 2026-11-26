"""镜像卷核心逻辑：两份定长块文件 + 在线补写 + 在线备份快照导出。

设计要点
- primary.bin / secondary.bin 各由 BLOCK_COUNT 个 BLOCK_SIZE 字节的定长块组成。
- 每个块维护一个单调递增的写入序号 seq；副盘是否追平看 pending 集合是否为空。
- 写入永远先落主盘并立即确认；副盘在线时由后台线程按块补写，
  补写速度可通过 delay_ms 调慢（慢写期间不持锁，主盘同一块仍可继续写入）。
- 副盘断开期间的写入只进主盘并记入 pending；重接后只补 pending 中的块。
- 补写中途再次断开会中断当前慢写等待，pending 原样保留，下次接入接着补。
- 只有副盘在线且 pending 为空（完全追平）时才允许从副盘读块。

在线备份（受理时快照 + 旧块暂存 / COW）
- start_backup() 只“受理”一轮备份：不预拷贝整盘，后台线程按块号 0..N-1 逐块导出，
  同一时刻最多一轮（status == running 时再次启动直接报错）。
- 快照语义是“受理时的主盘”。尚未导出的块在被改写前，先把受理时（首次改写前）的
  原始字节放进 _backup_staged 暂存字典；同一块反复改写只保留第一次暂存的受理内容、
  只占一个名额。块导出时优先取暂存字节并立刻弹出、释放名额。
- 一笔写入若需要新增暂存块、且新增后暂存块数会超过 staging_limit（即当前已暂存
  limit 个新块），则把本轮备份置为 failed 并记录原因；写入本身照常落主盘并确认。
- 导出延迟只 sleep 备份线程（锁外 Event.wait，可被中止/重置立即打断），不影响主盘写入。
- 导出先写 backup-draft.img，整卷 16 块全部成功后才 os.replace 原子替换
  mirror-image.img（页面下载的镜像）；失败 / 中止 / 重置都不会动已发布镜像。
- reset() 会置位本轮 cancel 事件并 join 备份线程，因此重置演练同时中止在途备份。
"""

from __future__ import annotations

import json
import os
import threading
import time
from typing import Optional

BLOCK_COUNT = 16
BLOCK_SIZE = 64
MAX_LOGS = 300

# 备份轮次状态
BK_IDLE = "idle"
BK_RUNNING = "running"
BK_SUCCESS = "success"
BK_FAILED = "failed"      # 暂存超上限 / 导出异常等
BK_ABORTED = "aborted"    # 人工中止 / 重置演练

IMAGE_FILENAME = "mirror-image.img"
DRAFT_FILENAME = "backup-draft.img"


class MirrorError(Exception):
    """业务错误，Flask 层统一转成 400。"""


def _now_hms() -> str:
    return time.strftime("%H:%M:%S")


class MirrorVolume:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.primary_path = os.path.join(data_dir, "primary.bin")
        self.secondary_path = os.path.join(data_dir, "secondary.bin")
        self.meta_path = os.path.join(data_dir, "meta.json")
        self.image_path = os.path.join(data_dir, IMAGE_FILENAME)
        self.draft_path = os.path.join(data_dir, DRAFT_FILENAME)

        self._lock = threading.RLock()
        # 有新待补块 / 重接时唤醒工作线程
        self._wake = threading.Event()
        # 断开副盘时中断正在进行的慢写等待
        self._abort = threading.Event()
        self._stop = threading.Event()

        # ---- 在线备份的线程原语（具体状态由 _format / _load_meta 补齐）----
        self._backup_cancel = threading.Event()
        self._backup_thread: Optional[threading.Thread] = None
        # 每轮一个唯一 token，防止 reset 后漏 join 的旧线程污染新状态
        self._backup_token: Optional[object] = None
        self._backup_run_seq = 0
        # 可下载镜像的元数据必须在 _format() 前就位；reset 调 _format 时保留它们
        self._image_updated_at: Optional[str] = None
        self._image_source: Optional[str] = None

        fresh = not (
            os.path.exists(self.primary_path)
            and os.path.exists(self.secondary_path)
            and os.path.exists(self.meta_path)
        )
        if fresh or os.path.getsize(self.primary_path) != BLOCK_COUNT * BLOCK_SIZE \
                or os.path.getsize(self.secondary_path) != BLOCK_COUNT * BLOCK_SIZE:
            self._format()
            # 首次初始化：发布一份初始基线镜像（这是“创建”，不是备份成功后的“替换”）
            self._publish_initial_image()
            self._log("初始化：两块盘已格式化为一致状态")
        else:
            self._load_meta()
            self._normalize_backup_after_load()
            self._log("启动：加载已有镜像卷状态")

        # 兼容旧数据目录：保证页面始终有一个“可下载镜像”（首次为主盘基线）
        if not os.path.exists(self.image_path):
            with open(self.primary_path, "rb") as src, open(self.image_path, "wb") as dst:
                dst.write(src.read())
            self._image_source = "primary-baseline"
            self._image_updated_at = _now_hms()
            self._persist_locked()

        self._worker = threading.Thread(target=self._sync_loop, name="resync", daemon=True)
        self._worker.start()
        if self._secondary_online and self._pending:
            self._wake.set()

    # ---------- 持久化 ----------

    def _format(self) -> None:
        # 只重新格式化主/副两块盘；可下载镜像不在此处替换
        # （需求：只有整卷备份成功后才替换可下载镜像，reset 也保留上一版）。
        with open(self.primary_path, "wb") as fp, open(self.secondary_path, "wb") as fs:
            for i in range(BLOCK_COUNT):
                payload = f"[init] block {i}".encode("utf-8")
                block = payload.ljust(BLOCK_SIZE, b"\x00")
                fp.write(block)
                fs.write(block)
        self._seqs = [0] * BLOCK_COUNT
        self._pending: set[int] = set()
        self._secondary_online = True
        self._delay_ms = 0
        self._current_block = -1
        self._logs: list[dict] = []

        # 备份子系统回到初始态（token 置空使旧线程失效）
        self._backup_status = BK_IDLE
        self._backup_error: Optional[str] = None
        self._backup_delay_ms = 0
        self._backup_staging_limit = BLOCK_COUNT
        self._backup_next = 0
        self._backup_current = -1
        self._backup_staged: dict[int, bytes] = {}
        self._backup_started_at: Optional[str] = None
        self._backup_finished_at: Optional[str] = None
        self._backup_token = None
        # 注意：_image_source / _image_updated_at 刻意保留，reset 不动已发布镜像
        try:
            os.remove(self.draft_path)
        except FileNotFoundError:
            pass
        self._persist_locked()

    def _publish_initial_image(self) -> None:
        """首次初始化时发布与初始主盘一致的基线可下载镜像。"""
        with open(self.primary_path, "rb") as src, open(self.image_path, "wb") as dst:
            dst.write(src.read())
        self._image_source = "initial"
        self._image_updated_at = _now_hms()
        self._persist_locked()

    def _persist_locked(self) -> None:
        meta = {
            "seqs": self._seqs,
            "pending": sorted(self._pending),
            "secondary_online": self._secondary_online,
            "delay_ms": self._delay_ms,
            "current_block": self._current_block,
            "logs": self._logs,
            "backup": {
                "status": self._backup_status,
                "error": self._backup_error,
                "delay_ms": self._backup_delay_ms,
                "staging_limit": self._backup_staging_limit,
                "run_seq": self._backup_run_seq,
                "next": self._backup_next,
                "current": self._backup_current,
                # 只持久化块号；暂存字节仅存内存，重启后本轮一律判为中断
                "staged": sorted(self._backup_staged.keys()),
                "started_at": self._backup_started_at,
                "finished_at": self._backup_finished_at,
                "image_updated_at": self._image_updated_at,
                "image_source": self._image_source,
            },
        }
        tmp = self.meta_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(meta, f, ensure_ascii=False, indent=2)
        os.replace(tmp, self.meta_path)

    def _load_meta(self) -> None:
        with open(self.meta_path, encoding="utf-8") as f:
            meta = json.load(f)
        self._seqs = list(meta["seqs"])
        self._pending = set(meta.get("pending", []))
        self._secondary_online = bool(meta.get("secondary_online", True))
        self._delay_ms = int(meta.get("delay_ms", 0))
        self._current_block = int(meta.get("current_block", -1))
        self._logs = list(meta.get("logs", []))

        b = dict(meta.get("backup") or {})
        self._backup_status = str(b.get("status", BK_IDLE))
        self._backup_error = b.get("error")
        self._backup_delay_ms = int(b.get("delay_ms", 0))
        self._backup_staging_limit = int(b.get("staging_limit", BLOCK_COUNT))
        self._backup_run_seq = int(b.get("run_seq", 0))
        self._backup_next = int(b.get("next", 0))
        self._backup_current = int(b.get("current", -1))
        # 暂存旧块字节不持久化：恢复后为空，running 会被改判 failed
        self._backup_staged = {}
        self._backup_started_at = b.get("started_at")
        self._backup_finished_at = b.get("finished_at")
        self._backup_token = None
        self._image_updated_at = b.get("image_updated_at")
        self._image_source = b.get("image_source", "initial")

    def _normalize_backup_after_load(self) -> None:
        """进程/容器重启后，不可能还有活着的备份线程：running 改判 failed。"""
        if self._backup_status == BK_RUNNING:
            self._backup_status = BK_FAILED
            self._backup_current = -1
            self._backup_error = "服务或容器重启，上一轮在途备份已中断"
            self._backup_finished_at = _now_hms()
            self._persist_locked()

    def _log(self, msg: str) -> None:
        with self._lock:
            self._logs.append({"t": _now_hms(), "msg": msg})
            if len(self._logs) > MAX_LOGS:
                self._logs = self._logs[-MAX_LOGS:]
            self._persist_locked()

    # ---------- 块读写基础 ----------

    @staticmethod
    def _validate_index(index: int) -> None:
        if not isinstance(index, int) or index < 0 or index >= BLOCK_COUNT:
            raise MirrorError(f"块号必须在 0..{BLOCK_COUNT - 1} 之间")

    @staticmethod
    def _encode(data: str) -> bytes:
        if data is None:
            raise MirrorError("缺少 data 字段")
        raw = str(data).encode("utf-8")
        if len(raw) > BLOCK_SIZE:
            raise MirrorError(f"内容超过块大小 {BLOCK_SIZE} 字节（当前 {len(raw)} 字节）")
        return raw.ljust(BLOCK_SIZE, b"\x00")

    @staticmethod
    def _decode(raw: bytes) -> str:
        return raw.rstrip(b"\x00").decode("utf-8", errors="replace")

    def _read_file(self, path: str, index: int) -> bytes:
        with open(path, "rb") as f:
            f.seek(index * BLOCK_SIZE)
            raw = f.read(BLOCK_SIZE)
        if len(raw) != BLOCK_SIZE:
            raise MirrorError("块文件损坏：读取长度不足")
        return raw

    def _write_file(self, path: str, index: int, block: bytes) -> None:
        with open(path, "r+b") as f:
            f.seek(index * BLOCK_SIZE)
            f.write(block)
            f.flush()
            os.fsync(f.fileno())

    # ---------- 对外操作 ----------

    def write_primary(self, index: int, data: str) -> dict:
        """写主盘并立即确认；副盘补写由后台线程完成。

        若当前有在途在线备份，还要在覆盖前做 COW 旧块暂存 / 上限判定。
        无论备份是否因此被终止，本写入都照常落盘并确认。
        """
        self._validate_index(index)
        block = self._encode(data)
        backup_killed = False
        with self._lock:
            # 必须在覆盖主盘之前留住“受理时内容”
            backup_killed = self._backup_cow_before_write_locked(index)

            self._write_file(self.primary_path, index, block)
            self._seqs[index] += 1
            seq = self._seqs[index]
            self._pending.add(index)
            staged_count = len(self._backup_staged)
            staging_limit = self._backup_staging_limit
            self._persist_locked()
            online = self._secondary_online
        self._log(
            f"主盘确认写入块 {index}（序号 {seq}）：{self._preview(data)}"
            + ("" if online else "；副盘离线，仅记账待补")
        )
        if backup_killed:
            self._log(
                f"块 {index} 的写入使旧块暂存需求超过上限 {staging_limit} 块，"
                "本轮在线备份终止；该写入仍已正常确认"
            )
        self._wake.set()
        return {
            "index": index,
            "seq": seq,
            "confirmed_on": "primary",
            "backup_aborted": backup_killed,
            "backup_staged_count": staged_count,
            "backup_staging_limit": staging_limit,
        }

    def _backup_cow_before_write_locked(self, index: int) -> bool:
        """在主盘块被覆盖前调用。返回 True 表示本次写入触发上限、备份已终止。"""
        if self._backup_status != BK_RUNNING:
            return False
        # 块号 < _backup_next 表示已经把受理时字节导出进 draft，无需再暂存。
        # index == _backup_next（含“正在延迟导出”的当前块）仍算未导出，必须暂存。
        if index < self._backup_next:
            return False
        if index in self._backup_staged:
            # 同一块反复改写：保留第一次暂存的受理时内容，不新增名额
            return False

        limit = self._backup_staging_limit
        if len(self._backup_staged) >= limit:
            # 这个新块一旦暂存，数量将是 len+1 > limit（len 已等于 limit）
            self._backup_status = BK_FAILED
            self._backup_error = (
                f"旧块暂存超过上限：块 {index} 在导出前被改写，需要新增 1 个暂存名额，"
                f"暂存块数将变为 {len(self._backup_staged) + 1}，"
                f"高于旧块暂存上限 {limit} 块；本轮备份已终止（写入照常确认）"
            )
            self._backup_current = -1
            self._backup_finished_at = _now_hms()
            if self._backup_cancel is not None:
                self._backup_cancel.set()
            return True

        # 首次改写：覆盖前读出的就是受理时（快照）内容
        self._backup_staged[index] = self._read_file(self.primary_path, index)
        return False

    def read_block(self, index: int, target: str) -> dict:
        self._validate_index(index)
        if target not in ("primary", "secondary"):
            raise MirrorError("target 只能是 primary 或 secondary")
        with self._lock:
            online = self._secondary_online
            pending = set(self._pending)
            if target == "secondary":
                if not online:
                    raise MirrorError("副盘已断开，无法读取")
                if pending:
                    raise MirrorError(
                        f"副盘尚未追平（还有 {len(pending)} 个待补块），拒绝读取"
                    )
                raw = self._read_file(self.secondary_path, index)
                source = "secondary"
            else:
                raw = self._read_file(self.primary_path, index)
                source = "primary"
            seq = self._seqs[index]
        return {"index": index, "source": source, "seq": seq, "data": self._decode(raw)}

    def disconnect_secondary(self) -> dict:
        with self._lock:
            if not self._secondary_online:
                raise MirrorError("副盘当前已是断开状态")
            self._secondary_online = False
            self._current_block = -1
            self._persist_locked()
        self._log("副盘已断开：主盘继续正常读写，漏写块计入待补集合")
        # 中断正在进行的慢写等待
        self._abort.set()
        self._wake.set()
        return {"secondary_online": False}

    def reconnect_secondary(self) -> dict:
        with self._lock:
            if self._secondary_online:
                raise MirrorError("副盘当前已在线")
            self._secondary_online = True
            self._persist_locked()
            n_pending = len(self._pending)
        self._log(
            f"副盘已重接：开始在线补写，待补 {n_pending} 块（只补漏写的块）"
        )
        self._abort.clear()
        self._wake.set()
        return {"secondary_online": True, "pending": n_pending}

    def set_delay(self, delay_ms: int) -> dict:
        if not isinstance(delay_ms, int) or delay_ms < 0 or delay_ms > 60000:
            raise MirrorError("delay_ms 必须是 0..60000 之间的整数（毫秒）")
        with self._lock:
            self._delay_ms = delay_ms
            self._persist_locked()
        self._log(f"补写速度调整：每块慢写 {delay_ms} ms")
        return {"delay_ms": delay_ms}

    # ---------- 在线备份：配置 / 启动 / 中止 ----------

    @staticmethod
    def _validate_backup_delay(delay_ms) -> int:
        try:
            value = int(delay_ms)
        except (TypeError, ValueError):
            raise MirrorError("导出延迟 delay_ms 必须是 0..60000 之间的整数（毫秒）")
        if value < 0 or value > 60000:
            raise MirrorError("导出延迟 delay_ms 必须是 0..60000 之间的整数（毫秒）")
        return value

    @staticmethod
    def _validate_staging_limit(staging_limit) -> int:
        try:
            value = int(staging_limit)
        except (TypeError, ValueError):
            raise MirrorError("旧块暂存上限 staging_limit 必须是非负整数（块数）")
        if value < 0 or value > 1_000_000:
            raise MirrorError("旧块暂存上限 staging_limit 必须是 0..1000000 之间的整数")
        return value

    def set_backup_config(self, delay_ms=None, staging_limit=None) -> dict:
        with self._lock:
            if self._backup_status == BK_RUNNING:
                raise MirrorError("本轮备份正在进行，配置将在下一轮生效（请先中止或等待结束）")
            if delay_ms is not None:
                self._backup_delay_ms = self._validate_backup_delay(delay_ms)
            if staging_limit is not None:
                self._backup_staging_limit = self._validate_staging_limit(staging_limit)
            self._persist_locked()
            result = {
                "delay_ms": self._backup_delay_ms,
                "staging_limit": self._backup_staging_limit,
            }
        self._log(
            f"备份设置：每块导出延迟 {result['delay_ms']} ms，"
            f"旧块暂存上限 {result['staging_limit']} 块"
        )
        return result

    def start_backup(self, delay_ms=None, staging_limit=None) -> dict:
        """受理一轮在线备份。一次只跑一轮；不预拷贝整盘。"""
        with self._lock:
            if self._backup_status == BK_RUNNING:
                raise MirrorError("已有一轮在线备份正在进行：一次只能跑一轮，请等待结束或先中止/重置")
            if delay_ms is not None:
                self._backup_delay_ms = self._validate_backup_delay(delay_ms)
            if staging_limit is not None:
                self._backup_staging_limit = self._validate_staging_limit(staging_limit)

            self._backup_run_seq += 1
            run_id = self._backup_run_seq
            self._backup_status = BK_RUNNING
            self._backup_error = None
            self._backup_next = 0
            self._backup_current = -1
            self._backup_staged = {}
            self._backup_started_at = _now_hms()
            self._backup_finished_at = None
            token = object()
            self._backup_token = token
            cancel = threading.Event()
            self._backup_cancel = cancel
            self._persist_locked()
            thread = threading.Thread(
                target=self._backup_worker,
                args=(run_id, token, cancel),
                name=f"backup-{run_id}",
                daemon=True,
            )
            self._backup_thread = thread
            used_delay = self._backup_delay_ms
            used_limit = self._backup_staging_limit

        # 旧 draft 先删掉；worker 也会以 w+b 截断。绝不在启动时预拷贝主盘。
        try:
            os.remove(self.draft_path)
        except OSError:
            pass

        thread.start()
        self._log(
            f"受理在线备份（第 {run_id} 轮）：按块号 0..{BLOCK_COUNT - 1} 逐块导出，"
            f"每块延迟 {used_delay} ms，旧块暂存上限 {used_limit} 块；启动不预拷贝整盘"
        )
        return {"started": True, "run_id": run_id, "backup": self.backup_state()}

    def abort_backup(self, reason: str = "值班员手动中止了本轮在线备份") -> dict:
        with self._lock:
            if self._backup_status != BK_RUNNING:
                raise MirrorError("当前没有正在进行的在线备份")
            self._backup_status = BK_ABORTED
            self._backup_error = reason
            self._backup_current = -1
            self._backup_finished_at = _now_hms()
            cancel = self._backup_cancel
            self._persist_locked()
        if cancel is not None:
            cancel.set()  # 立即打断块延迟等待
        self._log(reason)
        return {"aborted": True, "backup": self.backup_state()}

    def reset(self) -> dict:
        self._stop.set()
        self._abort.set()
        self._wake.set()
        with self._lock:
            had_backup = self._backup_status == BK_RUNNING
            backup_cancel = self._backup_cancel
            backup_thread = self._backup_thread

        # 先在锁外打断并回收备份线程，避免与重新格式化互相踩踏
        if backup_cancel is not None:
            backup_cancel.set()
        self._worker.join(timeout=2)
        if backup_thread is not None and backup_thread is not threading.current_thread():
            backup_thread.join(timeout=3)

        with self._lock:
            self._stop.clear()
            self._abort.clear()
            self._wake.clear()
            self._format()  # 备份状态一并回到 idle、token 失效、draft 删除；已发布镜像保留
            self._persist_locked()
            if had_backup:
                self._log("演练已重置：两盘恢复一致初始状态，在途在线备份已中止")
            else:
                self._log("演练已重置：两盘恢复一致初始状态")
            self._worker = threading.Thread(target=self._sync_loop, name="resync", daemon=True)
            self._worker.start()
        return {"reset": True, "backup_aborted": had_backup}

    def shutdown(self) -> None:
        self._stop.set()
        self._abort.set()
        self._wake.set()
        if self._backup_cancel is not None:
            self._backup_cancel.set()

    # ---------- 备份状态快照 ----------

    def backup_state(self) -> dict:
        with self._lock:
            return self._backup_info_locked()

    def _backup_info_locked(self) -> dict:
        try:
            image_size = os.path.getsize(self.image_path) if os.path.exists(self.image_path) else None
        except OSError:
            image_size = None
        exported = self._backup_next
        return {
            "status": self._backup_status,
            "running": self._backup_status == BK_RUNNING,
            "error": self._backup_error,
            "failure_reason": self._backup_error,
            "delay_ms": self._backup_delay_ms,
            "staging_limit": self._backup_staging_limit,
            "staged_count": len(self._backup_staged),
            "staged_blocks": sorted(self._backup_staged.keys()),
            "total_blocks": BLOCK_COUNT,
            "block_size": BLOCK_SIZE,
            "exported_blocks": exported,
            "current_block": self._backup_current,
            "percent": int(exported * 100 / BLOCK_COUNT),
            "run_id": self._backup_run_seq,
            "started_at": self._backup_started_at,
            "finished_at": self._backup_finished_at,
            "download_url": "/api/backup/download",
            "image_available": image_size is not None,
            "image": {
                "filename": IMAGE_FILENAME,
                "size": image_size,
                "updated_at": self._image_updated_at,
                "source": self._image_source,
                "download_url": "/api/backup/download",
            },
        }

    # ---------- 全量状态快照 ----------

    def state(self) -> dict:
        with self._lock:
            blocks = []
            for i in range(BLOCK_COUNT):
                p_raw = self._read_file(self.primary_path, i)
                if self._secondary_online:
                    s_raw = self._read_file(self.secondary_path, i)
                    secondary = self._decode(s_raw)
                else:
                    secondary = None
                blocks.append(
                    {
                        "index": i,
                        "seq": self._seqs[i],
                        "primary": self._decode(p_raw),
                        "secondary": secondary,
                        "pending": i in self._pending,
                        "syncing": i == self._current_block,
                        # 在线备份逐块导出视图
                        "backup_exported": i < self._backup_next,
                        "backup_exporting": (
                            self._backup_status == BK_RUNNING and i == self._backup_current
                        ),
                        "backup_staged": i in self._backup_staged,
                    }
                )
            backup = self._backup_info_locked()
            return {
                "block_count": BLOCK_COUNT,
                "block_size": BLOCK_SIZE,
                "secondary_online": self._secondary_online,
                "delay_ms": self._delay_ms,
                "current_block": self._current_block,
                "pending": sorted(self._pending),
                "caught_up": self._secondary_online and not self._pending,
                "blocks": blocks,
                "logs": list(self._logs[-80:]),
                # 嵌套备份对象
                "backup": backup,
                # 同时给一组扁平别名，方便不同调用方读取
                "backup_status": backup["status"],
                "backup_running": backup["running"],
                "backup_error": backup["error"],
                "backup_failure_reason": backup["failure_reason"],
                "backup_exported": backup["exported_blocks"],
                "backup_total": backup["total_blocks"],
                "backup_percent": backup["percent"],
                "backup_current_block": backup["current_block"],
                "backup_delay_ms": backup["delay_ms"],
                "backup_staging_limit": backup["staging_limit"],
                "backup_staged_count": backup["staged_count"],
                "backup_staged_blocks": backup["staged_blocks"],
                "backup_progress": {
                    "exported": backup["exported_blocks"],
                    "exported_blocks": backup["exported_blocks"],
                    "total": backup["total_blocks"],
                    "percent": backup["percent"],
                    "current_block": backup["current_block"],
                },
                # 数值型进度别名（0..100）
                "progress": backup["percent"],
                "progress_percent": backup["percent"],
                "progress_pct": backup["percent"],
                "backup_progress_percent": backup["percent"],
                "backup_download_url": backup["download_url"],
                "image_download_url": backup["download_url"],
                "download_ready": backup["image_available"],
                # 常见的无前缀别名
                "backup_in_progress": backup["running"],
                "backup_fail_reason": backup["failure_reason"],
                "staging_limit": backup["staging_limit"],
                "staged_count": backup["staged_count"],
                "staged_blocks": backup["staged_blocks"],
                "exported_blocks": backup["exported_blocks"],
            }

    # ---------- 后台补写线程 ----------

    def _sync_loop(self) -> None:
        while not self._stop.is_set():
            # 空闲等待：重接、新写入、断开都会唤醒
            self._wake.wait(timeout=5.0)
            self._wake.clear()
            while not self._stop.is_set():
                with self._lock:
                    if not self._secondary_online or not self._pending:
                        self._current_block = -1
                        self._persist_locked()
                        break
                    index = min(self._pending)
                    self._current_block = index
                    seq_at_start = self._seqs[index]
                    delay = self._delay_ms / 1000.0
                    self._abort.clear()
                    self._persist_locked()

                # 慢写等待放在锁外：期间主盘同一块的新写入不受阻塞
                if delay > 0 and self._abort.wait(delay):
                    with self._lock:
                        self._current_block = -1
                        self._persist_locked()
                    self._log(f"块 {index} 补写中途被断开打断，保留待补状态")
                    break

                with self._lock:
                    if self._stop.is_set():
                        return
                    if not self._secondary_online:
                        self._current_block = -1
                        self._persist_locked()
                        break
                    if self._seqs[index] != seq_at_start:
                        # 慢写期间主盘又确认了同一块的新写入：保留 pending，下轮补最新内容
                        self._current_block = -1
                        self._persist_locked()
                        continue
                    raw = self._read_file(self.primary_path, index)
                    self._write_file(self.secondary_path, index, raw)
                    self._pending.discard(index)
                    self._current_block = -1
                    self._persist_locked()
                self._log(f"副盘补写完成：块 {index}（序号 {seq_at_start}）")

    # ---------- 后台备份线程 ----------

    def _run_still_active_locked(self, run_id: int, token: object) -> bool:
        return (
            self._backup_token is token
            and self._backup_run_seq == run_id
            and self._backup_status == BK_RUNNING
        )

    def _backup_worker(self, run_id: int, token: object, cancel: threading.Event) -> None:
        """逐块导出受理时快照到 draft；全部成功后才原子替换可下载镜像。"""
        draft_fp = None
        try:
            # w+b 立即得到空文件：只建文件、绝不预拷贝整盘
            draft_fp = open(self.draft_path, "w+b")

            for i in range(BLOCK_COUNT):
                if cancel.is_set():
                    return
                delay_s = 0.0
                with self._lock:
                    if not self._run_still_active_locked(run_id, token):
                        return
                    self._backup_current = i
                    delay_s = self._backup_delay_ms / 1000.0
                    self._persist_locked()

                # 模拟“每块导出延迟”：只拖慢备份，锁外等待，主盘写入照常
                if delay_s > 0 and cancel.wait(delay_s):
                    # 终止方（超上限 / 人工 / 重置）已经写好状态，这里直接退出
                    return

                with self._lock:
                    if not self._run_still_active_locked(run_id, token):
                        return
                    # 关键：优先用 COW 暂存的受理时字节；没有暂存说明受理后未被改写，
                    # 此时主盘当前内容仍等于受理时内容。
                    if i in self._backup_staged:
                        raw = self._backup_staged.pop(i)  # 导出后释放名额
                    else:
                        raw = self._read_file(self.primary_path, i)
                    if len(raw) != BLOCK_SIZE:
                        raise MirrorError(f"块 {i} 导出长度异常：{len(raw)}")
                    draft_fp.seek(i * BLOCK_SIZE)
                    draft_fp.write(raw)
                    draft_fp.flush()

                    self._backup_next = i + 1
                    self._backup_current = -1
                    self._persist_locked()

            draft_fp.flush()
            os.fsync(draft_fp.fileno())
            draft_fp.close()
            draft_fp = None

            with self._lock:
                if not self._run_still_active_locked(run_id, token):
                    return
                if os.path.getsize(self.draft_path) != BLOCK_COUNT * BLOCK_SIZE:
                    raise MirrorError("备份文件总长度与整卷大小不符")
                # 整卷成功：原子替换页面可下载的镜像（失败轮次永远走不到这里）
                os.replace(self.draft_path, self.image_path)
                self._backup_status = BK_SUCCESS
                self._backup_next = BLOCK_COUNT
                self._backup_current = -1
                self._backup_error = None
                self._backup_finished_at = _now_hms()
                self._image_updated_at = self._backup_finished_at
                self._image_source = "backup"
                self._persist_locked()
            self._log(
                f"在线备份第 {run_id} 轮成功：{BLOCK_COUNT} 块已逐块导出，"
                "可下载镜像已原子替换为受理时主盘快照"
            )
        except Exception as exc:  # noqa: BLE001 - 任何异常都要落到失败原因上
            with self._lock:
                if self._backup_token is token and self._backup_run_seq == run_id:
                    self._backup_status = BK_FAILED
                    self._backup_current = -1
                    self._backup_error = f"备份导出异常：{exc}"
                    self._backup_finished_at = _now_hms()
                    self._persist_locked()
            self._log(f"在线备份第 {run_id} 轮失败：{exc}")
        finally:
            if draft_fp is not None:
                try:
                    draft_fp.close()
                except OSError:
                    pass

    @staticmethod
    def _preview(data) -> str:
        text = str(data).replace("\n", "\\n")
        return text if len(text) <= 24 else text[:24] + "…"
