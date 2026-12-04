#!/usr/bin/env python3
"""gdrive-115-rapid: Google Drive -> 115 视频只走秒传（不能秒传的跳过），小文件/元数据支持直传。

子命令:
  scan    一次性拉取 Google 源目录全量清单（路径/大小/SHA1），写入本地 SQLite 快照
  run     按快照逐个向 115 发起秒传；二次校验只按范围读取 Google 上的少量字节；
          字幕/nfo/海报等元数据小文件默认跳过，传 --upload-small 可直接下载上传（不走秒传）；
          支持 --auto-clean-below 自动清理白名单测试目录与回收站（小号测大库）及 --skip-sha1-file 跳过已有；
          每完成一个即记录完整秒传/上传参数（SQLite + JSONL）
  report  打印统计，并导出 ok / uploaded / in_115 / not_instant / error / no_hash / skipped CSV
  html    给目录清单 HTML 更新 115 可秒标签与整体统计（--update-tags），并可选加“一键复制秒传参数”按钮
  batch   115 原生批量操作（mkdirs / move / rename / delete / plan），带限速、串行锁、查重防覆盖与扩展名保护

示例:
  gd115.py scan   --src "https://drive.google.com/drive/folders/<ID>"
  gd115.py run    --src "<ID>" --dst-path "备份/剧集" --upload-small --limit 20
  gd115.py run    --src "<ID>" --dst-path "测试/剧集" --auto-clean-below 2T --clean-root "测试"
  gd115.py report --src "<ID>"
  gd115.py html   --in 清单.html --out 清单.rapid.html --update-tags
  gd115.py batch  mkdirs --path "待整理/2026/电影"
  gd115.py batch  move   --dst-path "待删除/洗版" --fids-file ids.txt --apply
  gd115.py batch  rename --map-file rename.json --apply
  gd115.py batch  delete --fids-file del.txt --apply
  gd115.py batch  plan   --file wash_plan.json --apply
"""
from __future__ import annotations

import argparse
import csv
import gzip
import json
import os
import re
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
import warnings
from concurrent.futures import ThreadPoolExecutor, as_completed
from hashlib import sha1 as sha1_hash
from pathlib import Path

from batch115 import (
    BatchConflictError,
    BatchError,
    BatchFatalError,
    CD2CacheSync,
    CookieReloginManager,
    DEFAULT_DELETE_BATCH,
    DEFAULT_MOVE_BATCH,
    DEFAULT_RENAME_BATCH,
    P115BatchOps,
    VALID_CONFLICT_ACTIONS,
    chunked,
    load_ids_from_file,
    parse_cookie_meta,
    parse_rename_entries,
    write_cookie_atomic,
)

warnings.filterwarnings("ignore")

__version__ = "0.4.2"

APP = "gdrive-115-rapid"
XDG_CONFIG = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")
XDG_STATE = Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state")
DEFAULT_COOKIE = Path(os.environ.get("GD115_COOKIE") or XDG_CONFIG / APP / "cookies-115.txt")
DEFAULT_AUTH_COOKIE = os.environ.get("GD115_AUTH_COOKIE", "").strip()
DEFAULT_STATE_DIR = Path(os.environ.get("GD115_STATE_DIR") or XDG_STATE / APP)
MAX_RATE = 5.0
DEFAULT_SOCKET_TIMEOUT = 30.0
DEFAULT_BATCH_SOCKET_TIMEOUT = 120.0
DEFAULT_UPLOAD_SMALL_MAX = "20M"


def log(msg: str) -> None:
    print(msg, flush=True)

# ---------------------------------------------------------------- 源目录解析

DRIVE_ID_RE = re.compile(r"[A-Za-z0-9_-]{19,}")


def parse_src(src: str) -> tuple[str | None, str]:
    """解析 --src，返回 (folder_id, remote 内相对路径)。

    - Drive 文件夹链接：.../folders/<ID>
    - id:<ID> 或形如 Drive ID 的裸字符串（19 位以上字母数字/-_，同时含字母和数字，且不含 /）
    - path:<路径> 或其他字符串：视为 remote 内路径
    """
    src = src.strip()
    if src.startswith("path:"):
        return None, src[5:].strip("/")
    if src.startswith("id:"):
        return src[3:], ""
    m = re.search(r"/folders/([A-Za-z0-9_-]+)", src)
    if m:
        return m.group(1), ""
    if DRIVE_ID_RE.fullmatch(src) and re.search(r"\d", src) and re.search(r"[A-Za-z]", src):
        return src, ""
    return None, src.strip("/")


def src_key(src: str) -> str:
    fid, path = parse_src(src)
    return fid or re.sub(r"[^\w.-]+", "_", path).strip("_") or "root"


def rclone_src_args(args) -> tuple[str, list[str]]:
    fid, path = parse_src(args.src)
    extra: list[str] = []
    if fid:
        extra += ["--drive-root-folder-id", fid]
    if args.drive_id:
        extra += ["--drive-team-drive", args.drive_id]
    return f"{args.remote}:{path}", extra

# ---------------------------------------------------------------- SQLite

SCHEMA = """
CREATE TABLE IF NOT EXISTS files(
  path TEXT PRIMARY KEY,
  size INTEGER NOT NULL,
  sha1 TEXT,
  mtime TEXT,
  gid TEXT,
  seen_scan INTEGER,
  status TEXT,            -- NULL=待处理 ok/not_instant/no_hash/error/skipped
  msg TEXT,
  pickcode TEXT,
  tries INTEGER DEFAULT 0,
  updated REAL
);
CREATE INDEX IF NOT EXISTS idx_status ON files(status);
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
-- 每处理完一个文件追加一行：info 为完整秒传参数与 115 返回摘要（JSON）
CREATE TABLE IF NOT EXISTS rapid_log(
  id INTEGER PRIMARY KEY,
  ts REAL NOT NULL,
  path TEXT NOT NULL,
  status TEXT NOT NULL,
  info TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_rapid_path ON rapid_log(path);
"""


class DB(sqlite3.Connection):
    db_path: Path


def db_path_for(args) -> Path:
    return Path(args.db) if args.db else Path(args.state_dir) / f"{src_key(args.src)}.db"


def open_db(args) -> DB:
    path = db_path_for(args)
    path.parent.mkdir(parents=True, exist_ok=True)
    con = DB(path, check_same_thread=False, isolation_level=None)
    con.execute("PRAGMA journal_mode=WAL")
    con.executescript(SCHEMA)
    con.db_path = path
    return con


def meta_get(con: DB, key: str) -> str | None:
    row = con.execute("SELECT v FROM meta WHERE k=?", (key,)).fetchone()
    return row[0] if row else None

# ---------------------------------------------------------------- scan

def apply_scan(con: DB, items: list[dict], src: str, scan_id: int) -> dict:
    """把 rclone lsjson 结果合并进快照。大小或 SHA1 变化的文件重置为待处理。"""
    stats = {"new": 0, "changed": 0}
    con.execute("BEGIN")
    for it in items:
        if it.get("IsDir"):
            continue
        path, size = it["Path"], int(it["Size"])
        h = ((it.get("Hashes") or {}).get("sha1") or "").lower() or None
        st = None if h else "no_hash"
        row = con.execute("SELECT size, sha1 FROM files WHERE path=?", (path,)).fetchone()
        if row is None:
            stats["new"] += 1
            con.execute("INSERT INTO files(path,size,sha1,mtime,gid,seen_scan,status) VALUES(?,?,?,?,?,?,?)",
                        (path, size, h, it.get("ModTime"), it.get("ID"), scan_id, st))
        elif (row[0], row[1]) != (size, h):
            stats["changed"] += 1
            con.execute("UPDATE files SET size=?,sha1=?,mtime=?,gid=?,seen_scan=?,status=?,msg=NULL,"
                        "pickcode=NULL,tries=0 WHERE path=?",
                        (size, h, it.get("ModTime"), it.get("ID"), scan_id, st, path))
        else:
            con.execute("UPDATE files SET seen_scan=? WHERE path=?", (scan_id, path))
    con.execute("INSERT OR REPLACE INTO meta VALUES('src',?),('last_scan',?)", (src, str(scan_id)))
    con.execute("COMMIT")
    stats["missing"] = con.execute("SELECT COUNT(*) FROM files WHERE seen_scan<>?", (scan_id,)).fetchone()[0]
    stats["files"], stats["bytes"] = con.execute(
        "SELECT COUNT(*), COALESCE(SUM(size),0) FROM files WHERE seen_scan=?", (scan_id,)).fetchone()
    stats["no_sha1"] = con.execute(
        "SELECT COUNT(*) FROM files WHERE seen_scan=? AND sha1 IS NULL", (scan_id,)).fetchone()[0]
    return stats


def cmd_scan(args) -> int:
    con = open_db(args)
    target, extra = rclone_src_args(args)
    cmd = ["rclone", "lsjson", "-R", "--files-only", "--hash", "--hash-type", "sha1", "--no-mimetype",
           target, *extra]
    if args.fast_list:
        cmd.append("--fast-list")
    for pat in args.include:
        cmd += ["--include", pat]
    for pat in args.exclude:
        cmd += ["--exclude", pat]
    if args.min_size:
        cmd += ["--min-size", args.min_size]
    log(f"[scan] {' '.join(cmd)}")
    t0 = time.time()
    proc = subprocess.run(cmd, capture_output=True)
    if proc.returncode != 0:
        log(f"[scan] rclone 失败 (exit {proc.returncode}):\n{proc.stderr.decode(errors='replace')[-2000:]}")
        return 1
    items = json.loads(proc.stdout or b"[]")
    s = apply_scan(con, items, args.src, int(time.time()))
    log(f"[scan] {time.time()-t0:.1f}s files={s['files']} size={s['bytes']/1024**3:.2f}GiB new={s['new']} "
        f"changed={s['changed']} no_sha1={s['no_sha1']} missing_since_last={s['missing']} db={con.db_path}")
    return 0

# ---------------------------------------------------------------- 限速 / 暂停

class RateLimiter:
    """全局等间隔限速：任意 1 秒窗口内调用数 <= rate。线程安全。"""

    def __init__(self, rate: float, clock=time.monotonic, sleep=time.sleep):
        self.interval = 1.0 / rate
        self.lock = threading.Lock()
        self.next_at = 0.0
        self.clock, self.sleep = clock, sleep

    def wait(self) -> None:
        with self.lock:
            now = self.clock()
            if self.next_at > now:
                self.sleep(self.next_at - now)
                now = self.next_at
            self.next_at = now + self.interval


class Pause:
    """命中风控后全局暂停，所有线程在发起 115 调用前等待。"""

    def __init__(self):
        self.until = 0.0
        self.lock = threading.Lock()

    def hit(self, seconds: float) -> None:
        with self.lock:
            self.until = max(self.until, time.monotonic() + seconds)

    def wait(self) -> None:
        while (d := self.until - time.monotonic()) > 0:
            time.sleep(min(d, 5))

# ---------------------------------------------------------------- Google 范围读取（rclone serve http）

class RangeReader:
    """后台启动一个只读的 rclone serve http，通过 HTTP Range 读取指定字节段。

    由 rclone 负责 OAuth 刷新、目录缓存与限流重试；读取块设为 256K，避免多读。
    """

    def __init__(self, args):
        target, extra = rclone_src_args(args)
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        cmd = ["rclone", "serve", "http", target, *extra, "--addr", f"127.0.0.1:{self.port}", "--read-only",
               "--dir-cache-time", "12h", "--vfs-read-chunk-size", "256k", "--vfs-read-chunk-size-limit", "1M",
               "--buffer-size", "0", "-q"]
        self.proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        for _ in range(150):
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.5):
                    return
            except OSError:
                if self.proc.poll() is not None:
                    err = self.proc.stderr.read().decode(errors="replace")[-1000:] if self.proc.stderr else ""
                    raise RuntimeError(f"rclone serve http 退出: {err}")
                time.sleep(0.2)
        self.close()
        raise RuntimeError("rclone serve http 启动超时")

    def read(self, path: str, rng: str) -> bytes:
        a, b = map(int, rng.split("-"))
        url = f"http://127.0.0.1:{self.port}/" + urllib.parse.quote(path)
        req = urllib.request.Request(url, headers={"Range": f"bytes={a}-{b}"})
        last: Exception | None = None
        for attempt in range(3):
            try:
                with urllib.request.urlopen(req, timeout=180) as r:
                    data = r.read()
                if len(data) != b - a + 1:
                    raise IOError(f"range 长度不符 {len(data)} != {b - a + 1}")
                return data
            except Exception as e:  # noqa: BLE001
                last = e
                time.sleep(2 * (attempt + 1))
        raise IOError(f"读取 {rng} 失败: {last}")

    def read_all(self, path: str, max_bytes: int = 0) -> bytes:
        """整文件读取（供元数据/字幕/海报等小文件直接上传使用，复用本地 rclone serve http）。"""
        url = f"http://127.0.0.1:{self.port}/" + urllib.parse.quote(path)
        req = urllib.request.Request(url)
        last: Exception | None = None
        for attempt in range(3):
            try:
                with urllib.request.urlopen(req, timeout=180) as r:
                    data = r.read(max_bytes + 1) if max_bytes > 0 else r.read()
                if max_bytes > 0 and len(data) > max_bytes:
                    raise IOError(f"文件超过小文件直传上限 {max_bytes} 字节")
                return data
            except Exception as e:  # noqa: BLE001
                last = e
                time.sleep(2 * (attempt + 1))
        raise IOError(f"读取完整文件失败: {last}")

    def close(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(5)
            except subprocess.TimeoutExpired:
                self.proc.kill()

# ---------------------------------------------------------------- 115

RISK_PAT = re.compile(r"频繁|过快|稍后|风控|too many|rate limit", re.I)
LOGIN_PAT = re.compile(r"登录|login|cookie", re.I)


class FatalError(BatchFatalError):
    """需要立即停止整个任务的错误（如 cookie 失效）。"""


def build_relogin_manager(
    work_cookie: Path,
    auth_cookie: str | Path | None,
    relogin_app: str = "",
    *,
    limiter: RateLimiter | None = None,
    pause: Pause | None = None,
) -> CookieReloginManager | None:
    auth_str = str(auth_cookie or "").strip()
    if not auth_str:
        return None
    return CookieReloginManager(
        work_cookie_path=Path(work_cookie),
        auth_cookie_path=Path(auth_str),
        target_app=relogin_app,
        limiter=limiter,
        pause=pause,
        fatal_cls=FatalError,
        logger=log,
    )


def load_client(cookie_file: Path, *, relogin_mgr: CookieReloginManager | None = None):
    try:
        from p115client import P115Client
    except ImportError as e:
        raise FatalError("未安装 p115client：请在 Python 3.12+ 的虚拟环境中执行 pip install -r requirements.txt") from e

    if not cookie_file.exists():
        if relogin_mgr is not None:
            client, _ = relogin_mgr.relogin(None, reason=f"工作 cookie 文件不存在: {cookie_file}")
            return client
        raise FatalError(f"找不到 cookie 文件 {cookie_file}，先运行 login115.py 扫码登录")
    cookie_str = cookie_file.read_text(encoding="utf-8").strip()
    if not cookie_str:
        if relogin_mgr is not None:
            client, _ = relogin_mgr.relogin(None, reason=f"工作 cookie 文件为空: {cookie_file}")
            return client
        raise FatalError(f"cookie 文件为空：{cookie_file}")
    client = P115Client(cookie_str)
    try:
        _ = client.user_id, client.user_key  # 预取上传所需 userid/userkey（1 次 115 调用）
    except Exception as e:  # noqa: BLE001
        if relogin_mgr is not None:
            client, _ = relogin_mgr.relogin(client, reason=f"启动校验失败: {type(e).__name__}: {e}")
            return client
        raise FatalError(f"115 cookie 无效或已过期，请重新运行 login115.py：{type(e).__name__}: {e}") from e
    return client


UPLOAD_INIT_API = "https://uplb.115.com/4.0/initupload.php"
UPLOAD_SAMPLE_API = "p115client:upload_file_sample"
RESP_KEYS = ("status", "statuscode", "statusmsg", "pickcode", "errno", "error", "message", "state")


def build_payload(path: str, size: int, sha1: str, pid: int, dst_path: str) -> dict:
    """upload_init 的业务参数；userid/userkey/sig/token 由 p115client 内部生成，不记录。"""
    rel_dir, _, name = path.rpartition("/")
    dirname = "/".join(p for p in (dst_path.strip("/"), rel_dir) if p)
    return {"filename": name, "fileid": sha1.upper(), "filesize": size, "target": f"U_1_{pid}", "path": dirname}


def resp_brief(resp: dict) -> dict:
    """115 返回只保留状态类字段（status=1 时的 OSS 回调等信息不记录）。"""
    return {k: resp[k] for k in RESP_KEYS if resp.get(k) not in (None, "")}


def upload_small_one(client, limiter: RateLimiter, pause: Pause, reader,
                     path: str, size: int, sha1: str | None, pid: int, dst_path: str,
                     max_bytes: int = 0, batch_ops: P115BatchOps | None = None,
                     relogin_mgr: CookieReloginManager | None = None) -> tuple[str, str, str | None, dict]:
    """对元数据/字幕/海报等小文件直接下载并上传到 115（不走秒传 initupload 流程）。

    通过本地 rclone serve http 读取完整内容后，调用 p115client.upload_file_sample 直传；
    当传入 batch_ops 且支持 fs_makedirs_app 时，先通过缓存的 fs_makedirs_app 一次性解析/创建目录 cid，
    避免每个小文件重复探测目录或触发 fs_dir_getid 405 拦截；返回 status="uploaded"（出错返回 "error"）。
    """
    if max_bytes > 0 and size > max_bytes:
        return "error", f"超过小文件直传上限 ({size} > {max_bytes})", None, {
            "mode": "direct_upload",
            "api": UPLOAD_SAMPLE_API,
            "upload_init": build_payload(path, size, sha1 or "", pid, dst_path),
        }
    rel_dir, _, name = path.rpartition("/")
    dirname = "/".join(p for p in (dst_path.strip("/"), rel_dir) if p)
    payload = build_payload(path, size, sha1 or "", pid, dst_path)
    info: dict = {"mode": "direct_upload", "api": UPLOAD_SAMPLE_API, "upload_init": payload}

    t0 = time.monotonic()
    data = reader.read_all(path, max_bytes=max_bytes)
    t1 = time.monotonic()

    upload_pid = pid
    upload_dirname = dirname
    if batch_ops is not None and dirname and hasattr(client, "fs_makedirs_app"):
        upload_pid = batch_ops.ensure_dir(dirname, pid=pid)
        upload_dirname = ""

    relogged = False
    while True:
        seen_gen = relogin_mgr.generation if relogin_mgr is not None else 0
        resp: dict = {}
        for attempt in range(3):
            pause.wait()
            limiter.wait()
            try:
                resp = client.upload_file_sample(data, pid=upload_pid, filename=name, dirname=upload_dirname)
                break
            except Exception as e:
                if relogin_mgr is not None and not relogged and LOGIN_PAT.search(str(e)):
                    client, _ = relogin_mgr.relogin(client, seen_generation=seen_gen, reason=f"upload_file_sample: {e}")
                    relogged = True
                    break
                if attempt == 2:
                    raise
                time.sleep(2 * (attempt + 1))
        else:
            pass
        if relogged and not resp:
            continue
        t2 = time.monotonic()
        timing = f"t={t1 - t0:.1f}/{t2 - t1:.1f}"

        info["resp"] = resp_brief(resp) if isinstance(resp, dict) else {"raw": str(resp)[:200]}
        data_obj = resp.get("data") if isinstance(resp, dict) and isinstance(resp.get("data"), dict) else {}
        pickcode = (resp.get("pickcode") if isinstance(resp, dict) else None) or data_obj.get("pickcode") or data_obj.get("pick_code")
        ok_state = bool(isinstance(resp, dict) and (resp.get("state") is True or resp.get("status") in (1, 2, True)))
        text = str((resp.get("error") or resp.get("message") or resp.get("statusmsg") or "") if isinstance(resp, dict) else resp)
        if ok_state:
            return "uploaded", f"direct_upload {timing}", pickcode, info
        code = resp.get("errno") or resp.get("statuscode") if isinstance(resp, dict) else None
        detail = f"state={resp.get('state') if isinstance(resp, dict) else None} code={code} {text} {timing}".strip()
        if RISK_PAT.search(text):
            pause.hit(60)
            return "error", f"risk: {detail}", None, info
        if LOGIN_PAT.search(text) or str(code) in ("99", "990001"):
            if relogin_mgr is not None and not relogged:
                client, _ = relogin_mgr.relogin(client, seen_generation=seen_gen, reason=detail)
                relogged = True
                continue
            raise FatalError(f"115 登录失效：{detail}")
        return "error", detail, None, info


def rapid_one(client, limiter: RateLimiter, pause: Pause, reader,
              path: str, size: int, sha1: str, pid: int, dst_path: str,
              relogin_mgr: CookieReloginManager | None = None) -> tuple[str, str, str | None, dict]:
    """对单个文件发起秒传，返回 (status, msg, pickcode, info)。绝不发起真实上传。

    115 initupload 返回 status: 2=秒传成功；7=需要二次校验（sign_check 给出字节范围）；1=需要真实上传。
    info 为完整秒传参数：{"upload_init": 最终提交的参数（含 sign_key/sign_val）, "sign_check", "first", "resp"}。
    """
    relogged = False
    while True:
        payload = build_payload(path, size, sha1, pid, dst_path)
        info: dict = {"upload_init": payload}
        seen_gen = relogin_mgr.generation if relogin_mgr is not None else 0

        def call() -> dict:
            nonlocal client, relogged
            for attempt in range(3):  # 接口偶发 HTTP 401/网络错误，重试；每次都计入限速
                pause.wait()
                limiter.wait()
                try:
                    return client.upload_init(dict(payload))
                except Exception as e:
                    if relogin_mgr is not None and not relogged and LOGIN_PAT.search(str(e)):
                        client, _ = relogin_mgr.relogin(client, seen_generation=seen_gen, reason=f"upload_init: {e}")
                        relogged = True
                        return client.upload_init(dict(payload))
                    if attempt == 2:
                        raise
                    time.sleep(2 * (attempt + 1))
            raise AssertionError("unreachable")

        t = [time.monotonic()]
        resp = call()
        t.append(time.monotonic())
        status = resp.get("status")
        if status == 7:
            info["first"] = resp_brief(resp)
            info["sign_check"] = resp["sign_check"]
            data = reader.read(path, resp["sign_check"])
            t.append(time.monotonic())
            payload["sign_key"] = resp["sign_key"]
            payload["sign_val"] = sha1_hash(data).hexdigest().upper()
            resp = call()
            t.append(time.monotonic())
            status = resp.get("status")
        info["resp"] = resp_brief(resp)
        timing = "t=" + "/".join(f"{b - a:.1f}" for a, b in zip(t, t[1:]))
        text = str(resp.get("statusmsg") or resp.get("error") or resp.get("message") or "")
        if status == 2:
            return "ok", timing, resp.get("pickcode"), info
        if status == 1:
            return "not_instant", f"需要真实上传，已放弃 {timing}", None, info
        code = resp.get("statuscode") or resp.get("errno")
        detail = f"status={status} code={resp.get('statuscode')} {text} {timing}".strip()
        if RISK_PAT.search(text) or resp.get("statuscode") == 405:
            pause.hit(60)
            return "error", f"risk: {detail}", None, info
        if LOGIN_PAT.search(text) or str(code) in ("99", "990001"):
            if relogin_mgr is not None and not relogged:
                client, _ = relogin_mgr.relogin(client, seen_generation=seen_gen, reason=detail)
                relogged = True
                continue
            raise FatalError(f"115 登录失效：{detail}")
        return "error", detail, None, info


class RapidLog:
    """每处理完一个文件立即记录：SQLite rapid_log 表 + 状态库旁的 <库名>.rapid.jsonl（逐行 flush）。"""

    def __init__(self, con: DB):
        self.con = con
        self.jsonl_path = con.db_path.with_suffix(".rapid.jsonl")
        self.fh = self.jsonl_path.open("a", encoding="utf-8")

    def write(self, path: str, status: str, msg: str, pickcode: str | None, info: dict | None) -> None:
        now = time.time()
        extra = dict(info or {})
        api_url = extra.pop("api", UPLOAD_INIT_API)
        rec = {"ts": time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(now)), "src_path": path,
               "status": status, "msg": msg, "pickcode": pickcode, "api": api_url, **extra}
        line = json.dumps(rec, ensure_ascii=False)
        self.con.execute("INSERT INTO rapid_log(ts,path,status,info) VALUES(?,?,?,?)", (now, path, status, line))
        self.fh.write(line + "\n")
        self.fh.flush()

    def close(self) -> None:
        self.fh.close()

# ---------------------------------------------------------------- 115 空间自动清理 / 已有 SHA1 跳过

SPACE_FULL_PAT = re.compile(r"code=410|剩余空间不足|空间不足", re.I)


def is_space_full_error(msg: str) -> bool:
    return bool(SPACE_FULL_PAT.search(msg or ""))


def load_sha1_set(path: Path) -> set[str]:
    """加载已有 115 SHA1 集合：支持 .json / .json.gz（list 或含 matched_shas/in_115_shas/rapid_ok_shas 的 dict）及每行一个 SHA1 的文本。"""
    opener = gzip.open if path.suffix.lower() == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as f:
        head = f.read(1)
        f.seek(0)
        if head in ("{", "["):
            raw = json.load(f)
            out: set[str] = set()
            if isinstance(raw, list):
                out.update(str(s).strip().upper() for s in raw if s)
            elif isinstance(raw, dict):
                for key in ("matched_shas", "in_115_shas", "rapid_ok_shas"):
                    vals = raw.get(key)
                    if isinstance(vals, list):
                        out.update(str(s).strip().upper() for s in vals if s)
                if isinstance(raw.get("matched"), dict):
                    out.update(str(k).strip().upper() for k in raw["matched"].keys() if k)
            return out
        return {line.strip().split()[0].upper() for line in f if line.strip() and not line.lstrip().startswith("#")}


def apply_existing_sha1_skips(con: DB, sha1_set: set[str]) -> int:
    """将待处理文件中已存在于 115 的 SHA1 标记为 in_115（跳过不再调用 115）。"""
    if not sha1_set:
        return 0
    scan = int(meta_get(con, "last_scan") or 0)
    rows = con.execute("SELECT path,sha1 FROM files WHERE status IS NULL AND sha1 IS NOT NULL AND seen_scan=?",
                       (scan,)).fetchall()
    marked = 0
    now = time.time()
    con.execute("BEGIN")
    for path, h in rows:
        if h and h.upper() in sha1_set:
            con.execute("UPDATE files SET status='in_115',msg='already_in_115',updated=? WHERE path=?", (now, path))
            marked += 1
    con.execute("COMMIT")
    return marked


PASS_ERR_PAT = re.compile(r"密码|密钥|password", re.I)


def _rb_items(rb: dict) -> list[dict]:
    data = (rb or {}).get("data")
    if isinstance(data, list):
        return [x for x in data if isinstance(x, dict)]
    if isinstance(data, dict):
        return [x for x in data.values() if isinstance(x, dict)]
    return []


def load_recycle_password(pass_file: str | None) -> str:
    """从单密码文件或环境变量 GD115_RECYCLE_PASS 读取唯一回收站密码（避免多密码试探及命令行泄露）。"""
    if pass_file:
        p = Path(pass_file)
        if not p.exists():
            raise FatalError(f"找不到回收站密码文件：{p}")
        return p.read_text(encoding="utf-8").strip()
    return os.environ.get("GD115_RECYCLE_PASS", "").strip()


class SpaceCleaner:
    """小号测大库自动空间保护：
    - 所有 115 调用均经过全局 RateLimiter 与 Pause 限速；
    - 仅删除显式 --clean-root 白名单内的测试目录（绝不从 --dst-path 隐式推导）；
    - 回收站仅按本次删除的目录名+父目录+删除时间匹配 tid 精准永久删除，绝不清空整个回收站；
    - 回收站安全密码只接受单个密码，密码错误立即停止，不做多密码轮询试探。
    """

    def __init__(self, client_factory, limiter: RateLimiter, pause: Pause, dst_cid: int,
                 whitelist: set[str], min_remain_bytes: int,
                 recycle_password: str = "", sleep=time.sleep, clock=time.time,
                 serial_lock: threading.Lock | None = None, on_cleaned=None):
        self.client_factory = client_factory
        self.limiter = limiter
        self.pause = pause
        self.dst_cid = dst_cid
        self.whitelist = {w.strip("/") for w in whitelist if w and w.strip("/")}
        self.min_remain_bytes = min_remain_bytes
        self.recycle_password = (recycle_password or "").strip()
        self.sleep = sleep
        self.clock = clock
        self.lock = serial_lock if serial_lock is not None else threading.Lock()
        self.on_cleaned = on_cleaned

    def _call(self, fn, *args, **kwargs):
        self.pause.wait()
        self.limiter.wait()
        return fn(*args, **kwargs)

    def remain_bytes(self, client=None) -> tuple[int, int]:
        last_err: Exception | None = None
        for attempt in range(3):
            try:
                cli = client if (client is not None and attempt == 0) else self.client_factory()
                sp = (self._call(cli.fs_index_info) or {}).get("data", {}).get("space_info", {})
                rem = int((sp.get("all_remain") or {}).get("size") or 0)
                tot = int((sp.get("all_total") or {}).get("size") or 0)
                return rem, tot
            except Exception as e:  # noqa: BLE001
                last_err = e
                self.sleep(3)
        raise RuntimeError(f"查询 115 剩余空间失败: {last_err}") from last_err

    def _select_rb_tids(self, rb: dict, target_names: set[str], since_ts: int) -> list[str]:
        tids: list[str] = []
        for it in _rb_items(rb):
            name = it.get("file_name") or it.get("n") or ""
            if name not in target_names:
                continue
            item_cid = it.get("cid")
            if item_cid is not None and str(item_cid) != "" and str(item_cid) != str(self.dst_cid):
                continue
            dtime = it.get("dtime")
            if dtime is not None and str(dtime).isdigit() and int(dtime) < since_ts:
                continue
            tid = it.get("id") or it.get("tid")
            if tid is not None and str(tid):
                tids.append(str(tid))
        return tids

    def clean(self, reason: str, client=None, wait_reclaim: bool = True) -> int:
        if not self.whitelist:
            raise FatalError("启用了 --auto-clean-below 但未显式指定 --clean-root 白名单目录，拒绝自动清理")
        with self.lock:
            cli = client or self.client_factory()
            rem_before, _ = self.remain_bytes(cli)
            log(f"[space] 触发自动清空间（{reason}）| 清理前剩余 {rem_before / 1024**4:.2f} TiB | 白名单={sorted(self.whitelist)}")

            del_since = int(self.clock()) - 30
            listing = self._call(cli.fs_files, {"cid": self.dst_cid, "limit": 200}) or {}
            del_ids: list = []
            del_names: set[str] = set()
            for it in listing.get("data") or []:
                # 只删除目录（不含 fid 字段）且名称严格在显式白名单内
                if "fid" not in it and it.get("n") in self.whitelist:
                    del_ids.append(it["cid"])
                    del_names.add(it["n"])
            if del_ids:
                last_resp: dict = {}
                for part in chunked(del_ids, DEFAULT_DELETE_BATCH):
                    last_resp = self._call(cli.fs_delete, part) or {}
                if self.on_cleaned:
                    self.on_cleaned()
                log(f"[space] 批量删除白名单测试目录 {sorted(del_names)} ({len(del_ids)} 项) "
                    f"-> state={last_resp.get('state')} err={last_resp.get('error', '')}")
                if wait_reclaim:
                    self.sleep(15)
            else:
                log("[space] 未发现白名单测试目录，跳过回收站清理")
                return rem_before

            # 仅精准永久删除本次刚删掉的白名单目录（按 tid 传参，绝不清空整个回收站）
            for attempt in range(1, 10):
                rb = self._call(cli.recyclebin_list, {"limit": 200, "o": "dtime", "asc": 0}) or {}
                tids = self._select_rb_tids(rb, del_names, del_since)
                if not tids:
                    if attempt == 1:
                        log("[space] 回收站中暂未出现目标目录条目，稍后重试检查…")
                        if wait_reclaim:
                            self.sleep(10)
                            continue
                    break
                rb_pass = int(rb.get("rb_pass") or 0)
                payload: dict = {"tid": ",".join(tids)}
                if rb_pass != 0:
                    if not self.recycle_password:
                        raise FatalError("115 回收站已开启安全密码，请通过 --recycle-pass-file 或 GD115_RECYCLE_PASS 提供密码")
                    payload["password"] = self.recycle_password
                res = self._call(cli.recyclebin_clean, payload) or {}
                err_txt = str(res.get("error") or res.get("message") or "")
                if res.get("state"):
                    log(f"[space] 已精准永久删除本次测试目录 (tids={tids})")
                    break
                if PASS_ERR_PAT.search(err_txt):
                    raise FatalError(f"115 回收站安全密码错误，已立即停止（不重试）：{err_txt}")
                log(f"[space] recyclebin_clean(tid) 未就绪 (attempt={attempt}): err={err_txt}")
                if wait_reclaim:
                    self.sleep(15)

            if wait_reclaim:
                for _ in range(10):
                    self.sleep(10)
                    rem_now, _ = self.remain_bytes(self.client_factory())
                    if rem_now > rem_before + 512 * 1024**3 or rem_now >= self.min_remain_bytes:
                        log(f"[space] 空间清理完成 | 当前剩余 {rem_now / 1024**4:.2f} TiB (+{(rem_now - rem_before) / 1024**4:.2f} TiB)")
                        return rem_now
            rem_now, _ = self.remain_bytes(cli)
            log(f"[space] 空间清理结束 | 当前剩余 {rem_now / 1024**4:.2f} TiB")
            return rem_now

    def ensure_space(self, reason: str = "定期检查") -> int:
        if self.min_remain_bytes <= 0:
            return -1
        rem, _ = self.remain_bytes(self.client_factory())
        if rem < self.min_remain_bytes:
            return self.clean(f"{reason}: {rem / 1024**4:.2f} TiB < {self.min_remain_bytes / 1024**4:.2f} TiB")
        return rem


# ---------------------------------------------------------------- 小文件跳过 / 直传

DEFAULT_SKIP_EXT = "nfo,srt,ass,ssa,sub,idx,sup,vtt,jpg,jpeg,png,webp"


def parse_size(s: str) -> int:
    m = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*([KMGT]?)i?B?\s*", s or "0", re.I)
    if not m:
        raise ValueError(f"无法解析大小：{s!r}")
    return int(float(m[1]) * 1024 ** " KMGT".index(m[2].upper() or " "))


def skip_reason(path: str, size: int, exts: set[str], below: int) -> str | None:
    name = path.rpartition("/")[2]
    ext = name.rpartition(".")[2].lower() if "." in name else ""
    if ext and ext in exts:
        return f"跳过：.{ext}"
    if size < below:
        return f"跳过：小于 {below} 字节"
    return None


def is_small_upload_candidate(path: str, size: int, exts: set[str], below: int, max_bytes: int) -> bool:
    """判断文件是否应走“直接下载上传”模式（命中元数据扩展名或小于阈值，且不超过直传上限）。"""
    if max_bytes > 0 and size > max_bytes:
        return False
    return skip_reason(path, size, exts, below) is not None


def apply_skips(con: DB, exts: set[str], below: int, upload_small: bool = False, upload_small_max: int = 0) -> int:
    """待处理文件中命中跳过规则的标为 skipped（不调用 115）；规则放宽或开启 --upload-small 时恢复为待处理。"""
    scan = int(meta_get(con, "last_scan") or 0)
    rows = con.execute("SELECT path,size,sha1,status FROM files WHERE (status IS NULL OR status='skipped' OR status='no_hash') "
                       "AND seen_scan=?", (scan,)).fetchall()
    skipped = 0
    con.execute("BEGIN")
    for path, size, h, st in rows:
        if st == "no_hash":
            # 无 SHA1 的小元数据文件在 --upload-small 下可直接上传，否则保持 no_hash
            if upload_small and is_small_upload_candidate(path, size, exts, below, upload_small_max):
                con.execute("UPDATE files SET status=NULL,msg=NULL WHERE path=?", (path,))
            continue
        if h is None:
            continue
        why = skip_reason(path, size, exts, below)
        if why and not (upload_small and (upload_small_max <= 0 or size <= upload_small_max)):
            skipped += 1
            if st is None:
                con.execute("UPDATE files SET status='skipped',msg=?,updated=? WHERE path=?", (why, time.time(), path))
        elif st == "skipped":
            con.execute("UPDATE files SET status=NULL,msg=NULL WHERE path=?", (path,))
    con.execute("COMMIT")
    return skipped


def select_todo(con: DB, retry_errors: bool, retry_not_instant: bool, limit: int,
                allow_no_hash: bool = False) -> list[tuple]:
    """只选最近一次 scan 仍存在的待处理文件；默认需带 SHA1，开启小文件直传时允许无 SHA1 的元数据文件。"""
    conds = ["status IS NULL"]
    if retry_errors:
        conds.append("status='error'")
    if retry_not_instant:
        conds.append("status='not_instant'")
    hash_cond = "" if allow_no_hash else "AND sha1 IS NOT NULL "
    sql = (f"SELECT path,size,sha1 FROM files WHERE ({' OR '.join(conds)}) {hash_cond}"
           f"AND seen_scan=? ORDER BY path")
    params: list = [int(meta_get(con, "last_scan") or 0)]
    if limit:
        sql += " LIMIT ?"
        params.append(limit)
    return con.execute(sql, params).fetchall()


def cmd_run(args) -> int:
    socket.setdefaulttimeout(DEFAULT_SOCKET_TIMEOUT)
    con = open_db(args)
    if not meta_get(con, "last_scan"):
        log(f"[run] 快照为空，先执行 scan（db={con.db_path}）")
        return 1

    exts = {e.strip().lower().lstrip(".") for e in args.skip_ext.split(",") if e.strip()}
    below = parse_size(args.skip_below)
    upload_small = bool(getattr(args, "upload_small", False))
    upload_small_max = parse_size(getattr(args, "upload_small_max", DEFAULT_UPLOAD_SMALL_MAX))
    n_skip = apply_skips(con, exts, below, upload_small=upload_small, upload_small_max=upload_small_max)
    if n_skip:
        log(f"[run] 跳过小文件/附属文件 {n_skip} 个（--skip-ext / --skip-below，不调用 115）")
    if upload_small:
        log(f"[run] 已开启元数据/小文件直传模式（命中 --skip-ext 或 <{args.skip_below} 且 <={args.upload_small_max} 不走秒传，直接上传）")

    # 可选跳过 115 已有 SHA1（放在 apply_skips 之后，连刚恢复的小文件若 115 已有也能跳过）
    for sf in getattr(args, "skip_sha1_file", []) or []:
        shas = load_sha1_set(Path(sf))
        n_in115 = apply_existing_sha1_skips(con, shas)
        log(f"[run] 加载 115 已有 SHA1 ({sf}): {len(shas):,} 条，跳过已存在文件 {n_in115:,} 个")

    todo = select_todo(con, args.retry_errors, args.retry_not_instant, args.limit, allow_no_hash=upload_small)
    log(f"[run] 待处理 {len(todo)} 个 -> 115 cid={args.dst_cid} path='{args.dst_path}' "
        f"rate={args.rate}/s workers={args.workers}")
    if not todo:
        return 0

    cookie_path = Path(args.cookie)
    limiter, pause = RateLimiter(args.rate), Pause()
    relogin_mgr = build_relogin_manager(
        cookie_path,
        getattr(args, "auth_cookie", ""),
        getattr(args, "relogin_app", ""),
        limiter=limiter,
        pause=pause,
    )
    try:
        client = load_client(cookie_path, relogin_mgr=relogin_mgr)
    except FatalError as e:
        log(f"[run] {e}")
        return 1

    batch_ops = P115BatchOps(client, limiter, pause, fatal_cls=FatalError, relogin_mgr=relogin_mgr)
    small_batch_ops = batch_ops if hasattr(client, "fs_makedirs_app") else None

    # 2. 可选自动清空间保护（小号测大库，所有调用走全局 limiter/pause，强制显式白名单，与批量操作共用串行锁）
    min_remain = parse_size(getattr(args, "auto_clean_below", "0") or "0")
    clean_every = max(1, int(getattr(args, "clean_every", 500) or 500))
    cleaner: SpaceCleaner | None = None
    if min_remain > 0:
        wl = {w.strip("/") for w in (getattr(args, "clean_root", []) or []) if w and w.strip("/")}
        if not wl:
            log("[run] 启用 --auto-clean-below 必须显式指定 --clean-root 白名单目录（绝不隐式推导）")
            return 1
        try:
            r_pwd = load_recycle_password(getattr(args, "recycle_pass_file", "") or None)
            cleaner = SpaceCleaner(lambda: load_client(cookie_path, relogin_mgr=relogin_mgr), limiter, pause,
                                   args.dst_cid, wl, min_remain, r_pwd,
                                   serial_lock=batch_ops.serial_lock, on_cleaned=batch_ops.clear_dir_cache)
            cleaner.ensure_space("启动前检查")
        except FatalError as e:
            log(f"[run] {e}")
            return 1

    reader = RangeReader(args)
    stop = threading.Event()
    fatal: list[str] = []
    counts: dict[str, int] = {}
    consec_err = 0
    t0 = time.time()

    def on_sigint(*_):
        if stop.is_set():
            os._exit(130)
        log("\n[run] 收到中断，等待在途请求结束（再按一次强制退出）…")
        stop.set()
    signal.signal(signal.SIGINT, on_sigint)

    def work(row):
        if stop.is_set():
            return row[0], None, "", None, None
        path, size, h = row
        use_direct = upload_small and is_small_upload_candidate(path, size, exts, below, upload_small_max)
        try:
            if use_direct:
                st, msg, pc, info = upload_small_one(client, limiter, pause, reader, path, size, h,
                                                     args.dst_cid, args.dst_path, max_bytes=upload_small_max,
                                                     batch_ops=small_batch_ops, relogin_mgr=relogin_mgr)
            else:
                if not h:
                    return path, "no_hash", "无 SHA1，无法秒传", None, None
                st, msg, pc, info = rapid_one(client, limiter, pause, reader, path, size, h, args.dst_cid, args.dst_path,
                                              relogin_mgr=relogin_mgr)
        except FatalError as e:
            fatal.append(str(e))
            stop.set()
            return path, None, "", None, None
        except Exception as e:  # noqa: BLE001
            st, msg, pc = "error", f"{type(e).__name__}: {e}"[:500], None
            info = {"upload_init": build_payload(path, size, h or "", args.dst_cid, args.dst_path)}
        return path, st, msg, pc, info

    done = 0
    rlog = RapidLog(con)
    try:
        # 分批提交，便于在批次间隙安全执行空间清理（避免清理期间并发写入冲突）
        batch_size = clean_every if cleaner else len(todo)
        pos = 0
        retry_410_queue: list[tuple] = []
        while pos < len(todo) and not stop.is_set():
            if cleaner:
                cleaner.ensure_space("分片前检查")
            batch = todo[pos:pos + batch_size]
            pos += len(batch)
            hit_410_rows: list[tuple] = []
            row_by_path = {r[0]: r for r in batch}
            with ThreadPoolExecutor(args.workers) as ex:
                for fut in as_completed([ex.submit(work, r) for r in batch]):
                    path, st, msg, pc, info = fut.result()
                    if st is None:
                        continue
                    if st == "error" and cleaner and is_space_full_error(msg):
                        hit_410_rows.append(row_by_path[path])
                        continue
                    done += 1
                    con.execute("UPDATE files SET status=?,msg=?,pickcode=?,tries=tries+1,updated=? WHERE path=?",
                                (st, msg, pc, time.time(), path))
                    if info is not None:
                        rlog.write(path, st, msg, pc, info)
                    counts[st] = counts.get(st, 0) + 1
                    consec_err = consec_err + 1 if st == "error" else 0
                    if st not in ("ok", "uploaded") or args.verbose:
                        log(f"[{st}] {path} {msg}")
                    if done % 20 == 0:
                        log(f"[run] {done}/{len(todo)} {counts} {done / max(time.time() - t0, 1e-6):.2f} 个/s")
                    if consec_err >= args.max_consec_errors and not stop.is_set():
                        log(f"[run] 连续 {consec_err} 个错误，停止")
                        stop.set()
            if hit_410_rows and cleaner and not stop.is_set():
                log(f"[space] 本批有 {len(hit_410_rows)} 个文件触发空间不足(410)，立即清理并重试…")
                cleaner.clean(f"触发 code=410 ({len(hit_410_rows)} 个文件)")
                client = load_client(cookie_path, relogin_mgr=relogin_mgr)
                batch_ops.client = client
                batch_ops.clear_dir_cache()
                # 将 410 文件插回队头重试（最多重试一轮，防止死循环）
                fresh_retry = [r for r in hit_410_rows if r[0] not in {x[0] for x in retry_410_queue}]
                retry_410_queue.extend(fresh_retry)
                todo = todo[:pos] + fresh_retry + todo[pos:]
    finally:
        reader.close()
        rlog.close()
    if fatal:
        log(f"[run] 致命错误，已停止：{fatal[0]}")
    log(f"[run] 结束 {done}/{len(todo)} {counts} 用时 {time.time() - t0:.0f}s db={con.db_path}")
    return 2 if stop.is_set() else 0

# ---------------------------------------------------------------- report

def cmd_report(args) -> int:
    path = db_path_for(args)
    if not path.exists():
        log(f"[report] 状态库不存在：{path}")
        return 1
    con = open_db(args)
    out_dir = Path(args.out) if args.out else con.db_path.with_suffix("")
    out_dir.mkdir(parents=True, exist_ok=True)
    log(f"{'status':<12}{'count':>8}{'GiB':>10}")
    for st, n, s in con.execute("SELECT COALESCE(status,'pending'),COUNT(*),COALESCE(SUM(size),0) "
                                "FROM files GROUP BY 1 ORDER BY 1"):
        log(f"{st:<12}{n:>8}{s / 1024**3:>10.2f}")
    for st in ("ok", "uploaded", "in_115", "not_instant", "error", "no_hash", "skipped"):
        with (out_dir / f"{st}.csv").open("w", newline="", encoding="utf-8-sig") as f:
            w = csv.writer(f)
            w.writerow(["path", "size", "sha1", "msg", "pickcode", "updated"])
            w.writerows(con.execute(
                "SELECT path,size,sha1,msg,pickcode,datetime(updated,'unixepoch','localtime') "
                "FROM files WHERE status=? ORDER BY path", (st,)))
    log(f"CSV -> {out_dir}")
    return 0

# ---------------------------------------------------------------- html：一键复制完整秒传参数
#
# 输入是内嵌 `const NODES = [...]` 的目录清单 HTML：
#   NODES[i] = [parent, name, totBytes, totFiles, totDirs, mtime, childIdxs, files]
#   files[j] = [name, size, mtime, sha1, ...]
# 文件完整路径 = 各级目录名用 / 连接（含根节点名）+ / + 文件名。
# 状态库 rapid_log 记录的 upload_init.path + / + filename 与之相同时按路径对应，否则按 SHA1+大小对应。

HTML_HOOK = "return pBtn + sBtn;"
HTML_SCRIPT_ANCHOR = "<script>\n"
# R 数组字段顺序
RAPID_FIELDS = ["status", "pickcode", "time", "target_idx", "path", "sign_check", "sign_key", "sign_val",
                "statuscode"]

RAPID_JS = r"""
const RAPID_FIELDS = %(fields)s;
let _rapidDirIdx = null;
function rapidLookup(relPath) {
  if (!_rapidDirIdx) { _rapidDirIdx = new Map(); for (let i = 0; i < NODE_PATH.length; i++) _rapidDirIdx.set(NODE_PATH[i], i); }
  const k = relPath.lastIndexOf('/');
  const dir = relPath.slice(0, k), name = relPath.slice(k + 1);
  const i = _rapidDirIdx.get(dir);
  if (i === undefined) return null;
  const fs = NODES[i][7];
  for (let j = 0; j < fs.length; j++) if (fs[j][0] === name) return { i, j, dir, f: fs[j], r: RAPID.R[i + ':' + j] };
  return null;
}
function rapidParams(relPath) {
  const L = rapidLookup(relPath);
  if (!L || !L.f[3]) return null;
  const p = { filename: L.f[0], fileid: String(L.f[3]).toUpperCase(), filesize: L.f[1] };
  const out = { api: RAPID.api, params: p };
  const r = L.r;
  if (r) {
    p.target = RAPID.T[r[3]];
    p.path = r[4] === null ? L.dir : r[4];
    if (r[6]) { p.sign_key = r[6]; p.sign_val = r[7]; out.sign_check = r[5]; }
    out.result = { status: r[0], pickcode: r[1], statuscode: r[8], time: r[2] };
  } else {
    if (RAPID.dstCid !== null) { p.target = 'U_1_' + RAPID.dstCid; p.path = L.dir; }
    out.result = { status: 'pending' };
  }
  return out;
}
function copyRapid(relPath) {
  const o = rapidParams(relPath);
  if (!o) { showToast('找不到该文件的秒传参数'); return; }
  const str = JSON.stringify(o, null, 2);
  const done = () => showToast('已复制完整秒传参数（' + o.result.status + '）');
  if (navigator.clipboard && navigator.clipboard.writeText) {
    navigator.clipboard.writeText(str).then(done, () => showToast('复制失败：浏览器拒绝访问剪贴板'));
  } else {
    const ta = document.createElement('textarea');
    ta.value = str; document.body.appendChild(ta); ta.select();
    document.execCommand('copy'); document.body.removeChild(ta); done();
  }
}
function rapidBtnHtml(relPath, sha1, sp) {
  if (!sha1) return '';
  const L = rapidLookup(relPath);
  const st = L && L.r ? L.r[0] : 'pending';
  const label = { ok: '已秒传', not_instant: '不能秒传', error: '出错', pending: '未跑' }[st] || st;
  return `<button class="cp-btn rp-btn rp-${esc(st)}" title="复制完整秒传参数（${esc(label)}）" onclick="${sp}copyRapid(${esc(JSON.stringify(relPath))})">秒</button>`;
}
"""

RAPID_CSS = """<style>
thead th.col-act{width:110px}
.rp-btn{font-weight:700}
.rp-ok{color:#16a34a}
.rp-not_instant{color:#d97706}
.rp-error{color:#dc2626}
.rp-pending{opacity:.6}
</style>
"""


def html_grab_span(text: str, name: str) -> tuple[object, int, int]:
    """解析 `const <name> = <JSON>`，返回 (obj, val_start, val_end)。"""
    key = f"const {name} = "
    i = text.find(key)
    if i < 0:
        raise ValueError(f"HTML 中找不到 `{key}`")
    val_start = i + len(key)
    obj, val_end = json.JSONDecoder().raw_decode(text, val_start)
    return obj, val_start, val_end


def html_grab(text: str, name: str):
    key = f"const {name} = "
    i = text.find(key)
    if i < 0:
        raise ValueError(f"HTML 中找不到 `{key}`")
    obj, _ = json.JSONDecoder().raw_decode(text, i + len(key))
    return obj, i


def _human_size(n: float) -> str:
    n = float(n or 0)
    for u in ("B", "KiB", "MiB", "GiB", "TiB", "PiB"):
        if n < 1024.0 or u == "PiB":
            return f"{int(n)} {u}" if u == "B" else f"{n:.2f} {u}"
        n /= 1024.0
    return f"{n:.2f} PiB"


def collect_115_instant_shas(db_paths: list[Path], extra_files: list[Path] | None = None) -> set[str]:
    """从状态库（ok / in_115 / uploaded）与可选外部 115 SHA1 清单汇总全部 115 可秒传 SHA1 集合。"""
    shas: set[str] = set()
    for p in db_paths:
        con = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
        try:
            if not con.execute("SELECT 1 FROM sqlite_master WHERE name='files'").fetchone():
                continue
            for (h,) in con.execute(
                "SELECT sha1 FROM files WHERE status IN ('ok','in_115','uploaded') AND sha1 IS NOT NULL"
            ):
                if h:
                    shas.add(str(h).upper())
        finally:
            con.close()
    for ef in extra_files or []:
        shas.update(load_sha1_set(ef))
    return shas


def apply_html_115_tags(text: str, instant_shas: set[str]) -> tuple[str, dict]:
    """按全量 115 可秒 SHA1 集合刷新 HTML 内的 NODES/META 统计，并将 GD+115 标签升级为简洁的 115 标签。"""
    meta, _, _ = html_grab_span(text, "META")
    nodes, _, _ = html_grab_span(text, "NODES")
    if not isinstance(meta, dict) or not isinstance(nodes, list) or not nodes:
        raise ValueError("HTML 中的 META / NODES 结构不符")

    # 1. 更新每个文件的 item[4]（1=115可秒），自底向上汇总每个目录的 n[8]（115可秒数）和字节数
    sub_115_cnt = [0] * len(nodes)
    sub_115_bytes = [0] * len(nodes)
    for i in range(len(nodes) - 1, -1, -1):
        n = nodes[i]
        c_cnt = 0
        c_bytes = 0
        for f in n[7] or []:
            sha = str(f[3]).upper() if len(f) >= 4 and f[3] else ""
            if sha and sha in instant_shas:
                if len(f) == 4:
                    f.append(1)
                elif len(f) > 4:
                    f[4] = 1
                c_cnt += 1
                c_bytes += int(f[1] or 0)
            elif len(f) > 4:
                del f[4:]
        for ci in n[6] or []:
            c_cnt += sub_115_cnt[ci]
            c_bytes += sub_115_bytes[ci]
        sub_115_cnt[i] = c_cnt
        sub_115_bytes[i] = c_bytes
        if len(n) <= 8:
            while len(n) < 8:
                n.append(0)
            n.append(c_cnt)
        else:
            n[8] = c_cnt

    tot_files = int(nodes[0][3])
    in115_files = sub_115_cnt[0]
    only_gd_files = max(0, tot_files - in115_files)
    in115_bytes = sub_115_bytes[0]
    all_pct = round(in115_files * 100.0 / max(1, tot_files), 1)

    # 2. 更新 META 整体统计、卡片与源目录分项
    meta["has115Cmp"] = True
    meta["in115Files"] = in115_files
    meta["onlyGdFiles"] = only_gd_files
    meta["in115Bytes"] = in115_bytes
    meta["in115SizeStr"] = _human_size(in115_bytes)
    if isinstance(meta.get("specs"), dict):
        meta["specs"]["in_115"] = in115_files
        meta["specs"]["only_gd"] = only_gd_files

    for card in meta.get("cards") or []:
        idx = int(card.get("idx", 0))
        if not (0 <= idx < len(nodes)):
            continue
        cf = int(nodes[idx][3])
        c115 = sub_115_cnt[idx]
        cb = sub_115_bytes[idx]
        cp = round(c115 * 100.0 / max(1, cf), 1)
        if idx == 0:
            card["meta"] = f"115可秒 {cp}% ({_human_size(cb)}) · 仅GD {max(0, cf - c115):,}"
        else:
            card["meta"] = f"{cf:,} 文件 · 115可秒 {cp}% ({_human_size(cb)})"

    for src in meta.get("sources") or []:
        idx = int(src.get("idx", -1))
        if 0 <= idx < len(nodes):
            sf = int(nodes[idx][3])
            s115 = sub_115_cnt[idx]
            sb = sub_115_bytes[idx]
            src["in115Files"] = s115
            src["onlyGdFiles"] = max(0, sf - s115)
            src["in115Bytes"] = sb
            src["in115SizeStr"] = _human_size(sb)

    # 3. 精确替换 const META 与 const NODES（按位置倒序替换避免偏移错位）
    _, m_s, m_e = html_grab_span(text, "META")
    _, n_s, n_e = html_grab_span(text, "NODES")
    meta_blob = json.dumps(meta, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")
    nodes_blob = json.dumps(nodes, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")
    spans = sorted([(m_s, m_e, meta_blob), (n_s, n_e, nodes_blob)], reverse=True)
    for s, e, blob in spans:
        text = text[:s] + blob + text[e:]

    # 4. 标签文案升级：GD+115 -> 115，防止卡片统计被省略号截断
    replacements = [
        (">GD+115 全备<", ">115 全可秒<"),
        (">GD+115<", ">115<"),
        ("'GD+115 双盘'", "'115 可秒'"),
        ("'仅 GD 独有'", "'仅 GD (不可秒)'"),
        ("115已备 ", "115可秒 "),
        ("115 已备 ", "115 可秒 "),
        ("white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }\n.card-bar",
         "line-height: 1.35; word-break: break-word; }\n.card-bar"),
    ]
    for old, new in replacements:
        text = text.replace(old, new)

    stats = {
        "total_files": tot_files,
        "in115_files": in115_files,
        "only_gd_files": only_gd_files,
        "in115_pct": all_pct,
        "in115_size": _human_size(in115_bytes),
    }
    return text, stats


def load_rapid_records(db_paths: list[Path]) -> list[dict]:
    """每个状态库每个源路径取最后一条记录。"""
    recs: list[dict] = []
    for p in db_paths:
        con = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
        try:
            if not con.execute("SELECT 1 FROM sqlite_master WHERE name='rapid_log'").fetchone():
                continue
            for (info,) in con.execute("SELECT info FROM rapid_log WHERE id IN "
                                       "(SELECT MAX(id) FROM rapid_log GROUP BY path) ORDER BY ts, id"):
                recs.append(json.loads(info))
        finally:
            con.close()
    return recs


def build_rapid_map(nodes: list, records: list[dict]) -> tuple[dict, list[str], dict]:
    """把秒传记录对应到 HTML 文件，返回 (R, T, stats)。R 的键为 "节点序号:文件序号"。"""
    dir_path: list[str] = [""] * len(nodes)
    by_path: dict[str, tuple[str, str]] = {}
    by_hash: dict[tuple[str, int], list[tuple[str, str]]] = {}
    for i, n in enumerate(nodes):
        dir_path[i] = n[1] if n[0] < 0 else f"{dir_path[n[0]]}/{n[1]}"
        for j, f in enumerate(n[7] or []):
            key = (f"{i}:{j}", dir_path[i])
            by_path[f"{dir_path[i]}/{f[0]}"] = key
            if len(f) > 3 and f[3]:
                by_hash.setdefault((str(f[3]).upper(), int(f[1])), []).append(key)

    targets: list[str] = []
    R: dict[str, list] = {}
    via_path: set[str] = set()
    stats = {"records": len(records), "by_path": 0, "by_sha1": 0, "unmatched": 0}

    def put(key: str, d: str, rec: dict, ui: dict, exact: bool) -> None:
        old = R.get(key)
        if old is not None:
            if key in via_path and not exact:  # 已按路径对应的不被 SHA1 对应覆盖
                return
            same_kind = (key in via_path) == exact
            if same_kind and old[0] == "ok" and rec.get("status") != "ok":  # 同类对应时成功记录优先
                return
        tgt = ui.get("target", "")
        if tgt not in targets:
            targets.append(tgt)
        resp = rec.get("resp") or {}
        R[key] = [rec.get("status"), rec.get("pickcode"), rec.get("ts"), targets.index(tgt),
                  None if ui.get("path", "") == d else ui.get("path", ""), rec.get("sign_check"),
                  ui.get("sign_key"), ui.get("sign_val"), resp.get("statuscode")]
        if exact:
            via_path.add(key)

    for rec in records:
        ui = rec.get("upload_init") or {}
        if not ui.get("fileid"):
            stats["unmatched"] += 1
            continue
        full = "/".join(p for p in (ui.get("path", ""), ui.get("filename", "")) if p)
        hit = by_path.get(full)
        if hit:
            stats["by_path"] += 1
            put(hit[0], hit[1], rec, ui, True)
            continue
        keys = by_hash.get((str(ui["fileid"]).upper(), int(ui.get("filesize") or 0)), [])
        if not keys:
            stats["unmatched"] += 1
            continue
        stats["by_sha1"] += 1
        for key, d in keys:
            put(key, d, rec, ui, False)
    stats["files_with_record"] = len(R)
    return R, targets, stats


def render_rapid_html(text: str, R: dict, targets: list[str], dst_cid: int | None) -> str:
    if text.count(HTML_HOOK) != 1:
        raise ValueError(f"HTML 结构不符：`{HTML_HOOK}` 应恰好出现 1 次（实际 {text.count(HTML_HOOK)}）")
    _, meta_at = html_grab(text, "NODES")
    anchor = text.rfind(HTML_SCRIPT_ANCHOR, 0, meta_at)
    if anchor < 0:
        raise ValueError("HTML 结构不符：找不到内嵌数据所在的 <script>")
    data = {"api": UPLOAD_INIT_API, "dstCid": dst_cid, "T": targets, "R": R}
    blob = json.dumps(data, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")
    inject = (RAPID_CSS + "<script>\nconst RAPID = " + blob + ";\n"
              + RAPID_JS % {"fields": json.dumps(RAPID_FIELDS)} + "</script>\n")
    text = text[:anchor] + inject + text[anchor:]
    return text.replace(HTML_HOOK, "return pBtn + sBtn + rapidBtnHtml(relPath, sha1, sp);")


def cmd_html(args) -> int:
    src = Path(args.input)
    out = Path(args.out) if args.out else src.with_name(src.stem + ".rapid.html")
    dbs = [Path(p) for p in args.db] or sorted(Path(args.state_dir).glob("*.db"))
    extra_sha1 = [Path(p) for p in (getattr(args, "extra_115_sha1", None) or [])]
    update_tags = bool(getattr(args, "update_tags", False))
    no_rapid_btn = bool(getattr(args, "no_rapid_btn", False))
    text = src.read_text(encoding="utf-8")
    try:
        tag_stats = None
        if update_tags:
            instant_shas = collect_115_instant_shas(dbs, extra_sha1)
            text, tag_stats = apply_html_115_tags(text, instant_shas)
        if not no_rapid_btn:
            nodes, _ = html_grab(text, "NODES")
            R, targets, stats = build_rapid_map(nodes, load_rapid_records(dbs))
            html = render_rapid_html(text, R, targets, args.dst_cid)
        else:
            html = text
            stats = None
    except ValueError as e:
        log(f"[html] {e}")
        return 1
    out.write_text(html, encoding="utf-8")
    if tag_stats:
        log(f"[html] 115标签与统计已更新：115可秒 {tag_stats['in115_files']:,}/{tag_stats['total_files']:,} "
            f"({tag_stats['in115_pct']}%, {tag_stats['in115_size']}) · 仅GD {tag_stats['only_gd_files']:,}")
    if stats:
        log(f"[html] 状态库 {len(dbs)} 个，记录 {stats['records']}（按路径 {stats['by_path']}，按 SHA1 {stats['by_sha1']}，"
            f"未对应 {stats['unmatched']}），带记录文件 {stats['files_with_record']} -> {out}")
    else:
        log(f"[html] 已输出 -> {out}")
    return 0

# ---------------------------------------------------------------- batch (115 批量 API)


def _collect_cli_ids(fids: list[str], fids_file: str) -> list[str]:
    out = list(fids or [])
    if fids_file:
        out.extend(load_ids_from_file(Path(fids_file)))
    return out


def cmd_batch(args) -> int:
    socket.setdefaulttimeout(DEFAULT_BATCH_SOCKET_TIMEOUT)
    action = args.batch_cmd
    as_json = bool(getattr(args, "json_out", False))
    cookie_path = Path(args.cookie)
    limiter, pause = RateLimiter(args.rate), Pause()
    relogin_mgr = build_relogin_manager(
        cookie_path,
        getattr(args, "auth_cookie", ""),
        getattr(args, "relogin_app", ""),
        limiter=limiter,
        pause=pause,
    )

    if action == "relogin":
        if relogin_mgr is None:
            log("[batch relogin] 必须通过 --auth-cookie 或环境变量 GD115_AUTH_COOKIE 指定母 cookie 文件")
            return 1
        try:
            new_client, new_cookie = relogin_mgr.relogin(None, reason="手动/脚本触发自动续登")
            uid, ssoent, app = parse_cookie_meta(new_cookie)
            res = {"ok": True, "user_id": uid or str(getattr(new_client, "user_id", "")),
                   "ssoent": ssoent, "app": app, "cookie_file": str(cookie_path)}
            if as_json:
                print(json.dumps(res, ensure_ascii=False, indent=2))
            else:
                log(f"[batch relogin] 续登成功 user_id={res['user_id']} app={res['app']} ({res['ssoent']}) -> {cookie_path}")
            return 0
        except (BatchError, FatalError, ValueError, OSError) as e:
            log(f"[batch relogin] 失败：{e}")
            return 1

    dry_run = bool(getattr(args, "dry_run", False)) if action == "mkdirs" else (not bool(getattr(args, "apply", False)))

    client = None
    if not dry_run:
        try:
            client = load_client(cookie_path, relogin_mgr=relogin_mgr)
        except FatalError as e:
            log(f"[batch] {e}")
            return 1

    cd2_sync = None
    cd2_db_arg = str(getattr(args, "cd2_db", "") or "").strip()
    if cd2_db_arg and not dry_run:
        cd2_user = str(getattr(args, "cd2_user", "") or "").strip()
        if not cd2_user and client is not None:
            cd2_user = str(getattr(client, "user_id", "") or "").strip()
        if not cd2_user and cookie_path.exists():
            cd2_user = parse_cookie_meta(cookie_path.read_text(encoding="utf-8").strip())[0] or ""
        cd2_sync = CD2CacheSync(cd2_db_arg, api_user=cd2_user, logger=None if as_json else log)

    ops = P115BatchOps(
        client,
        limiter,
        pause,
        fatal_cls=FatalError,
        relogin_mgr=relogin_mgr,
        cd2_sync=cd2_sync,
        logger=None if as_json else log,
    )
    try:
        if action == "mkdirs":
            paths = list(args.path or [])
            if args.paths_file:
                for line in Path(args.paths_file).read_text(encoding="utf-8").splitlines():
                    line = line.strip()
                    if line and not line.startswith("#"):
                        paths.append(line)
            if not paths:
                log("[batch mkdirs] 请通过 --path 或 --paths-file 指定至少一个目录路径")
                return 1
            res = ops.ensure_dirs(paths, pid=args.pid, dry_run=dry_run)
            if as_json:
                print(json.dumps({"dry_run": dry_run, "pid": args.pid, "dirs": res}, ensure_ascii=False, indent=2))
            else:
                mode = "[DRY-RUN] " if dry_run else ""
                for p_str, cid in res.items():
                    log(f"[batch mkdirs] {mode}pid={args.pid} {p_str} -> cid={cid}")
            return 0

        if action == "move":
            ids = _collect_cli_ids(args.fid, args.fids_file)
            if not ids:
                log("[batch move] 请通过 --fid 或 --fids-file 指定至少一个文件/目录 ID")
                return 1
            res = ops.batch_move(
                ids,
                dst_cid=args.dst_cid,
                dst_path=args.dst_path,
                base_pid=args.pid,
                check_conflict=not args.no_check_conflict,
                on_conflict=args.on_conflict,
                verify_dst=not args.no_verify_dst,
                chunk_size=args.chunk_size,
                dry_run=dry_run,
            )
            if as_json:
                print(json.dumps(res, ensure_ascii=False, indent=2))
            else:
                mode = "[DRY-RUN] " if dry_run else ""
                log(f"[batch move] {mode}target=(cid={res['dst_cid']}, path={res['dst_path']!r}) "
                    f"requested={res['requested']} moved={res['moved']} "
                    f"skipped_conflicts={len(res['skipped_conflicts'])} chunks={res['chunks']}")
            return 0

        if action == "rename":
            pairs: list[tuple[str, str]] = []
            old_names: dict[str, str] = {}
            for item in args.pair or []:
                if "=" not in item:
                    log(f"[batch rename] --pair 格式应为 FID=NEW_NAME，收到：{item!r}")
                    return 1
                fid, new_name = item.split("=", 1)
                pairs.append((fid.strip(), new_name))
            if args.map_file:
                raw = json.loads(Path(args.map_file).read_text(encoding="utf-8"))
                file_pairs, file_olds = parse_rename_entries(raw)
                pairs.extend(file_pairs)
                old_names.update(file_olds)
            if not pairs:
                log("[batch rename] 请通过 --pair 或 --map-file 指定至少一个改名映射")
                return 1
            res = ops.batch_rename(
                pairs,
                chunk_size=args.chunk_size,
                old_names=old_names or None,
                allow_ext_change=args.allow_ext_change,
                dry_run=dry_run,
            )
            if as_json:
                print(json.dumps(res, ensure_ascii=False, indent=2))
            else:
                mode = "[DRY-RUN] " if dry_run else ""
                log(f"[batch rename] {mode}requested={res['requested']} renamed={res['renamed']} "
                    f"unchanged={res['unchanged']} chunks={res['chunks']}")
            return 0

        if action == "delete":
            ids = _collect_cli_ids(args.fid, args.fids_file)
            if not ids:
                log("[batch delete] 请通过 --fid 或 --fids-file 指定至少一个文件/目录 ID")
                return 1
            res = ops.batch_delete(ids, chunk_size=args.chunk_size, dry_run=dry_run)
            if as_json:
                print(json.dumps(res, ensure_ascii=False, indent=2))
            else:
                mode = "[DRY-RUN] " if dry_run else ""
                log(f"[batch delete] {mode}requested={res['requested']} deleted={res['deleted']} chunks={res['chunks']}")
            return 0

        if action == "plan":
            plan_data = json.loads(Path(args.file).read_text(encoding="utf-8"))
            res = ops.execute_plan(plan_data, dry_run=dry_run)
            if as_json:
                print(json.dumps(res, ensure_ascii=False, indent=2))
            else:
                mode = "[DRY-RUN] " if dry_run else ""
                n_dirs = len(res["mkdirs"])
                n_ren = (res["renames"] or {}).get("requested", 0)
                n_mov = sum(m.get("requested", 0) for m in res["moves"])
                n_del = (res["deletes"] or {}).get("requested", 0)
                log(f"[batch plan] {mode}mkdirs={n_dirs} renames={n_ren} moves={n_mov} ({len(res['moves'])} 组) deletes={n_del}")
            return 0

        log(f"[batch] 未知子动作：{action}")
        return 1
    except (BatchConflictError, BatchError, FatalError, ValueError, OSError) as e:
        log(f"[batch {action}] 失败：{e}")
        return 1

# ---------------------------------------------------------------- main

def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="gd115.py", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = ap.add_subparsers(dest="cmd", required=True)

    def common(p):
        p.add_argument("--src", required=True,
                       help="Google 源：文件夹链接 / 文件夹 ID / remote 内路径（可加前缀 id: 或 path: 强制指定）")
        p.add_argument("--remote", default="gd", help="rclone remote 名（默认 gd）")
        p.add_argument("--drive-id", default="", help="团队盘 ID，覆盖 remote 中的 team_drive")
        p.add_argument("--state-dir", default=str(DEFAULT_STATE_DIR),
                       help=f"状态目录（默认 {DEFAULT_STATE_DIR}，可用环境变量 GD115_STATE_DIR）")
        p.add_argument("--db", default="", help="直接指定状态库文件，优先于 --state-dir")

    p = sub.add_parser("scan", help="拉取 Google 全量清单到本地快照")
    common(p)
    p.add_argument("--include", action="append", default=[], help="rclone --include 过滤，可重复")
    p.add_argument("--exclude", action="append", default=[], help="rclone --exclude 过滤，可重复")
    p.add_argument("--min-size", default="", help="只要不小于该大小的文件，如 1M")
    p.add_argument("--fast-list", action="store_true", help="给 rclone 加 --fast-list（大目录可能更快）")
    p.set_defaults(func=cmd_scan)

    p = sub.add_parser("run", help="执行秒传（可选小文件/元数据直传与小号自动清空间）")
    common(p)
    p.add_argument("--dst-cid", type=int, default=0, help="115 目标目录 ID（默认 0 = 根目录）")
    p.add_argument("--dst-path", default="", help="dst-cid 下的相对路径，不存在会自动创建")
    p.add_argument("--cookie", default=str(DEFAULT_COOKIE),
                   help=f"115 工作 cookie 文件（默认 {DEFAULT_COOKIE}，可用环境变量 GD115_COOKIE）")
    p.add_argument("--auth-cookie", default=DEFAULT_AUTH_COOKIE,
                   help="115 母 cookie 文件（可用环境变量 GD115_AUTH_COOKIE）；工作 cookie 失效时用不同设备端自动无感重登")
    p.add_argument("--relogin-app", default="",
                   help="自动重登目标工作端（如 wechatmini / os_linux；留空默认从原工作 cookie UID 自动识别）")
    p.add_argument("--rate", type=float, default=3.0, help=f"115 调用上限，次/秒（默认 3，最大 {MAX_RATE:g}）")
    p.add_argument("--workers", type=int, default=4, help="并发数（默认 4）")
    p.add_argument("--limit", type=int, default=0, help="本次最多处理 N 个，试跑用")
    p.add_argument("--retry-errors", action="store_true", help="重试之前出错的文件")
    p.add_argument("--retry-not-instant", action="store_true", help="重试之前不能秒传的文件")
    p.add_argument("--max-consec-errors", type=int, default=20, help="连续出错多少个就停止（默认 20）")
    p.add_argument("--skip-ext", default=DEFAULT_SKIP_EXT,
                   help=f"跳过或直传的附属/元数据扩展名，逗号分隔（默认 {DEFAULT_SKIP_EXT}；传空串关闭）")
    p.add_argument("--skip-below", default="1M", help="小于该大小的文件跳过或直传（默认 1M；0 关闭）")
    p.add_argument("--upload-small", action="store_true",
                   help="对命中 --skip-ext 或小于 --skip-below 的元数据/小文件直接下载并上传到 115（不走秒传）")
    p.add_argument("--upload-small-max", default=DEFAULT_UPLOAD_SMALL_MAX,
                   help=f"--upload-small 单文件大小上限（默认 {DEFAULT_UPLOAD_SMALL_MAX}，防止大文件误走直传）")
    p.add_argument("--skip-sha1-file", action="append", default=[],
                   help="115 已有 SHA1 清单（.json/.json.gz/.txt），命中直接标为 in_115 跳过，可重复")
    p.add_argument("--auto-clean-below", default="0",
                   help="小号测大库自动清空间阈值，如 2T / 5T（默认 0 关闭）；需显式配合 --clean-root 使用，仅精准清理本次删除目录")
    p.add_argument("--clean-root", action="append", default=[],
                   help="允许自动删除的 115 测试顶层目录白名单（可重复；启用 --auto-clean-below 时必填，绝不隐式取 --dst-path）")
    p.add_argument("--clean-every", type=int, default=500,
                   help="启用 --auto-clean-below 时每处理多少个文件检查一次剩余空间（默认 500）")
    p.add_argument("--recycle-pass-file", default="",
                   help="115 回收站单密码文件路径（也可用环境变量 GD115_RECYCLE_PASS 提供单个密码，避免命令行泄露与多密码试探）")
    p.add_argument("-v", "--verbose", action="store_true", help="成功的文件也逐条打印")
    p.set_defaults(func=cmd_run)

    p = sub.add_parser("report", help="打印统计并导出 CSV")
    common(p)
    p.add_argument("--out", default="", help="CSV 输出目录（默认与状态库同名的目录）")
    p.set_defaults(func=cmd_report)

    p = sub.add_parser("html", help="给目录清单 HTML 更新 115 标签/整体统计，或加“一键复制秒传参数”按钮")
    p.add_argument("--in", dest="input", required=True, help="输入 HTML（内嵌 const NODES 的目录清单）")
    p.add_argument("--out", default="", help="输出 HTML（默认 <输入名>.rapid.html）")
    p.add_argument("--db", action="append", default=[], help="状态库，可重复；默认 --state-dir 下全部 *.db")
    p.add_argument("--state-dir", default=str(DEFAULT_STATE_DIR), help=f"状态目录（默认 {DEFAULT_STATE_DIR}）")
    p.add_argument("--dst-cid", type=int, default=None,
                   help="未跑文件复制时补上的 115 目标目录 ID（path 取清单中的目录路径）")
    p.add_argument("--update-tags", action="store_true",
                   help="根据状态库（ok/in_115/uploaded）及 --extra-115-sha1 更新 HTML 的 115 可秒标签与整体统计卡片")
    p.add_argument("--extra-115-sha1", action="append", default=[],
                   help="配合 --update-tags 合并额外的 115 存量 SHA1 清单（.json/.json.gz/.txt），可重复")
    p.add_argument("--no-rapid-btn", action="store_true",
                   help="仅更新标签与统计，不注入每行的“秒”复制按钮")
    p.set_defaults(func=cmd_html)

    pb = sub.add_parser("batch", help="115 原生批量操作（mkdirs / move / rename / delete / plan / relogin）")
    bsub = pb.add_subparsers(dest="batch_cmd", required=True)

    def batch_common(sp):
        sp.add_argument("--cookie", default=str(DEFAULT_COOKIE),
                        help=f"115 工作 cookie 文件（默认 {DEFAULT_COOKIE}，可用环境变量 GD115_COOKIE）")
        sp.add_argument("--auth-cookie", default=DEFAULT_AUTH_COOKIE,
                        help="115 母 cookie 文件（可用环境变量 GD115_AUTH_COOKIE）；工作 cookie 失效时自动无感重登")
        sp.add_argument("--relogin-app", default="",
                        help="自动重登目标工作端（如 wechatmini / os_linux；留空默认从工作 cookie UID 自动识别）")
        sp.add_argument("--rate", type=float, default=3.0,
                        help=f"115 调用上限，次/秒（默认 3，最大 {MAX_RATE:g}）")
        sp.add_argument("--cd2-db", default="",
                        help="可选：CloudDrive2 dir_cache.sqlite 路径（默认关闭；指定后在 115 批量删除/改名/移动成功后自动按当前账号回写同步本地缓存）")
        sp.add_argument("--cd2-user", default="",
                        help="配合 --cd2-db 使用的 115 api_user（留空自动取当前 cookie 的 user_id，防止多账号串写）")
        sp.add_argument("--json", dest="json_out", action="store_true", help="以 JSON 格式输出结果")

    bp = bsub.add_parser("mkdirs", help="通过 fs_makedirs_app 一次创建多级目录并幂等返回 cid（替代 fs_dir_getid）")
    batch_common(bp)
    bp.add_argument("--pid", type=int, default=0, help="基准父目录 cid（默认 0）")
    bp.add_argument("--path", action="append", default=[], help="要创建的相对目录路径，可重复")
    bp.add_argument("--paths-file", default="", help="目录路径列表文件（每行一条路径）")
    bp.add_argument("--dry-run", action="store_true", help="仅预览路径，不调用 115")
    bp.set_defaults(func=cmd_batch)

    bp = bsub.add_parser("move", help="串行批量移动（单批最多 50,000，默认先 fs_move_check_conflict 防覆盖）")
    batch_common(bp)
    bp.add_argument("--pid", type=int, default=0, help="搭配 --dst-path 使用的基准父目录 cid（默认 0）")
    bp.add_argument("--dst-cid", type=int, default=None, help="目标目录 cid（会先校验存在防悬空节点）")
    bp.add_argument("--dst-path", default="", help="目标目录相对路径（先用 fs_makedirs_app 确保存在）")
    bp.add_argument("--fid", action="append", default=[], help="要移动的文件/目录 ID，可重复")
    bp.add_argument("--fids-file", default="", help="ID 列表文件（每行一个 ID 或 JSON 数组）")
    bp.add_argument("--on-conflict", choices=VALID_CONFLICT_ACTIONS, default="skip",
                    help="检测到同名冲突时的处理策略（默认 skip 跳过冲突项防覆盖）")
    bp.add_argument("--no-check-conflict", action="store_true", help="跳过移动前 fs_move_check_conflict 检查")
    bp.add_argument("--no-verify-dst", action="store_true", help="跳过 --dst-cid 存在性校验（慎用，不存在会造成悬空节点）")
    bp.add_argument("--chunk-size", type=int, default=DEFAULT_MOVE_BATCH,
                    help=f"每批移动数量（默认 {DEFAULT_MOVE_BATCH}，上限 50000）")
    bp.add_argument("--apply", action="store_true", help="实际执行移动（默认仅 dry-run 预览）")
    bp.set_defaults(func=cmd_batch)

    bp = bsub.add_parser("rename", help="跨目录全局攒批改名（fs_rename，默认每批 1,000 个，带扩展名防截断保护）")
    batch_common(bp)
    bp.add_argument("--pair", action="append", default=[], help="改名条目 FID=NEW_NAME，可重复")
    bp.add_argument("--map-file", default="", help="改名映射 JSON 文件（支持 dict / [[fid,name]] / [{fid,old_name,new_name}]）")
    bp.add_argument("--allow-ext-change", action="store_true", help="允许变更扩展名（默认拒绝，防 115 截断）")
    bp.add_argument("--chunk-size", type=int, default=DEFAULT_RENAME_BATCH,
                    help=f"每批改名数量（默认 {DEFAULT_RENAME_BATCH}，上限 1000）")
    bp.add_argument("--apply", action="store_true", help="实际执行改名（默认仅 dry-run 预览）")
    bp.set_defaults(func=cmd_batch)

    bp = bsub.add_parser("delete", help="串行批量删除（fs_delete，默认仅 dry-run 预览）")
    batch_common(bp)
    bp.add_argument("--fid", action="append", default=[], help="要删除的文件/目录 ID，可重复")
    bp.add_argument("--fids-file", default="", help="ID 列表文件（每行一个 ID 或 JSON 数组）")
    bp.add_argument("--chunk-size", type=int, default=DEFAULT_DELETE_BATCH,
                    help=f"每批删除数量（默认 {DEFAULT_DELETE_BATCH}）")
    bp.add_argument("--apply", action="store_true", help="实际执行删除（默认仅 dry-run 预览）")
    bp.set_defaults(func=cmd_batch)

    bp = bsub.add_parser("plan", help="按顺序执行 JSON 批量计划（mkdirs -> renames -> moves -> deletes）")
    batch_common(bp)
    bp.add_argument("--file", required=True, help="批量计划 JSON 文件路径")
    bp.add_argument("--apply", action="store_true", help="实际执行计划（默认仅 dry-run 预览）")
    bp.set_defaults(func=cmd_batch)

    bp = bsub.add_parser("relogin", help="用母 cookie (--auth-cookie) 无感签发新的工作 cookie 并写回 --cookie")
    batch_common(bp)
    bp.set_defaults(func=cmd_batch)
    return ap


def main(argv: list[str] | None = None) -> int:
    ap = build_parser()
    args = ap.parse_args(argv)
    if args.cmd == "run":
        if not 0 < args.rate <= MAX_RATE:
            ap.error(f"--rate 必须在 (0, {MAX_RATE:g}] 之间")
        if args.workers < 1:
            ap.error("--workers 至少为 1")
        for opt in ("skip_below", "upload_small_max", "auto_clean_below"):
            try:
                parse_size(getattr(args, opt))
            except ValueError as e:
                ap.error(f"--{opt.replace('_', '-')}：{e}")
        if parse_size(args.auto_clean_below) > 0 and not [w for w in args.clean_root if w.strip("/")]:
            ap.error("启用 --auto-clean-below 时必须显式指定至少一个 --clean-root 白名单目录")
    if args.cmd == "batch":
        if not 0 < args.rate <= MAX_RATE:
            ap.error(f"--rate 必须在 (0, {MAX_RATE:g}] 之间")
        if args.batch_cmd == "move" and args.dst_cid is None and not (args.dst_path or "").strip():
            ap.error("batch move 必须指定 --dst-cid 或 --dst-path")
    if args.cmd in ("scan", "run") and not shutil.which("rclone"):
        ap.error("找不到 rclone，请先安装并加入 PATH")
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
