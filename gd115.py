#!/usr/bin/env python3
"""gdrive-115-rapid: Google Drive -> 115 只走秒传，不能秒传的不上传，记录后跳过。

子命令:
  scan    一次性拉取 Google 源目录全量清单（路径/大小/SHA1），写入本地 SQLite 快照
  run     按快照逐个向 115 发起秒传；二次校验只按范围读取 Google 上的少量字节；
          字幕/nfo/海报等小文件直接跳过；每完成一个即记录完整秒传参数（SQLite + JSONL）
  report  打印统计，并导出 ok / not_instant / error / no_hash / skipped 五个 CSV
  html    给目录清单 HTML 的每个文件加“一键复制完整秒传参数”按钮

示例:
  gd115.py scan   --src "https://drive.google.com/drive/folders/<ID>"
  gd115.py run    --src "<ID>" --dst-path "备份/剧集" --limit 20
  gd115.py report --src "<ID>"
  gd115.py html   --in 清单.html --out 清单.rapid.html
"""
from __future__ import annotations

import argparse
import csv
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

warnings.filterwarnings("ignore")

__version__ = "0.1.0"

APP = "gdrive-115-rapid"
XDG_CONFIG = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")
XDG_STATE = Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state")
DEFAULT_COOKIE = Path(os.environ.get("GD115_COOKIE") or XDG_CONFIG / APP / "cookies-115.txt")
DEFAULT_STATE_DIR = Path(os.environ.get("GD115_STATE_DIR") or XDG_STATE / APP)
MAX_RATE = 5.0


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


class FatalError(Exception):
    """需要立即停止整个任务的错误（如 cookie 失效）。"""


def load_client(cookie_file: Path):
    try:
        from p115client import P115Client
    except ImportError as e:
        raise FatalError("未安装 p115client：请在 Python 3.12+ 的虚拟环境中执行 pip install -r requirements.txt") from e

    if not cookie_file.exists():
        raise FatalError(f"找不到 cookie 文件 {cookie_file}，先运行 login115.py 扫码登录")
    client = P115Client(cookie_file.read_text().strip())
    try:
        _ = client.user_id, client.user_key  # 预取上传所需 userid/userkey（1 次 115 调用）
    except Exception as e:  # noqa: BLE001
        raise FatalError(f"115 cookie 无效或已过期，请重新运行 login115.py：{type(e).__name__}: {e}") from e
    return client


UPLOAD_INIT_API = "https://uplb.115.com/4.0/initupload.php"
RESP_KEYS = ("status", "statuscode", "statusmsg", "pickcode", "errno", "error", "message")


def build_payload(path: str, size: int, sha1: str, pid: int, dst_path: str) -> dict:
    """upload_init 的业务参数；userid/userkey/sig/token 由 p115client 内部生成，不记录。"""
    rel_dir, _, name = path.rpartition("/")
    dirname = "/".join(p for p in (dst_path.strip("/"), rel_dir) if p)
    return {"filename": name, "fileid": sha1.upper(), "filesize": size, "target": f"U_1_{pid}", "path": dirname}


def resp_brief(resp: dict) -> dict:
    """115 返回只保留状态类字段（status=1 时的 OSS 回调等信息不记录）。"""
    return {k: resp[k] for k in RESP_KEYS if resp.get(k) not in (None, "")}


def rapid_one(client, limiter: RateLimiter, pause: Pause, reader,
              path: str, size: int, sha1: str, pid: int, dst_path: str) -> tuple[str, str, str | None, dict]:
    """对单个文件发起秒传，返回 (status, msg, pickcode, info)。绝不发起真实上传。

    115 initupload 返回 status: 2=秒传成功；7=需要二次校验（sign_check 给出字节范围）；1=需要真实上传。
    info 为完整秒传参数：{"upload_init": 最终提交的参数（含 sign_key/sign_val）, "sign_check", "first", "resp"}。
    """
    payload = build_payload(path, size, sha1, pid, dst_path)
    info: dict = {"upload_init": payload}

    def call() -> dict:
        for attempt in range(3):  # 接口偶发 HTTP 401/网络错误，重试；每次都计入限速
            pause.wait()
            limiter.wait()
            try:
                return client.upload_init(dict(payload))
            except Exception:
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
    detail = f"status={status} code={resp.get('statuscode')} {text} {timing}".strip()
    if RISK_PAT.search(text) or resp.get("statuscode") == 405:
        pause.hit(60)
        return "error", f"risk: {detail}", None, info
    if LOGIN_PAT.search(text):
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
        rec = {"ts": time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(now)), "src_path": path,
               "status": status, "msg": msg, "pickcode": pickcode, "api": UPLOAD_INIT_API, **(info or {})}
        line = json.dumps(rec, ensure_ascii=False)
        self.con.execute("INSERT INTO rapid_log(ts,path,status,info) VALUES(?,?,?,?)", (now, path, status, line))
        self.fh.write(line + "\n")
        self.fh.flush()

    def close(self) -> None:
        self.fh.close()

# ---------------------------------------------------------------- 小文件跳过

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


def apply_skips(con: DB, exts: set[str], below: int) -> int:
    """待处理文件中命中跳过规则的标为 skipped（不调用 115）；规则放宽后，原 skipped 的恢复为待处理。"""
    scan = int(meta_get(con, "last_scan") or 0)
    rows = con.execute("SELECT path,size,status FROM files WHERE (status IS NULL OR status='skipped') "
                       "AND sha1 IS NOT NULL AND seen_scan=?", (scan,)).fetchall()
    skipped = 0
    con.execute("BEGIN")
    for path, size, st in rows:
        why = skip_reason(path, size, exts, below)
        if why:
            skipped += 1
            if st is None:
                con.execute("UPDATE files SET status='skipped',msg=?,updated=? WHERE path=?", (why, time.time(), path))
        elif st == "skipped":
            con.execute("UPDATE files SET status=NULL,msg=NULL WHERE path=?", (path,))
    con.execute("COMMIT")
    return skipped


def select_todo(con: DB, retry_errors: bool, retry_not_instant: bool, limit: int) -> list[tuple]:
    """只选最近一次 scan 仍存在、带 SHA1 的待处理文件。"""
    conds = ["status IS NULL"]
    if retry_errors:
        conds.append("status='error'")
    if retry_not_instant:
        conds.append("status='not_instant'")
    sql = (f"SELECT path,size,sha1 FROM files WHERE ({' OR '.join(conds)}) AND sha1 IS NOT NULL "
           f"AND seen_scan=? ORDER BY path")
    params: list = [int(meta_get(con, "last_scan") or 0)]
    if limit:
        sql += " LIMIT ?"
        params.append(limit)
    return con.execute(sql, params).fetchall()


def cmd_run(args) -> int:
    con = open_db(args)
    if not meta_get(con, "last_scan"):
        log(f"[run] 快照为空，先执行 scan（db={con.db_path}）")
        return 1
    exts = {e.strip().lower().lstrip(".") for e in args.skip_ext.split(",") if e.strip()}
    n_skip = apply_skips(con, exts, parse_size(args.skip_below))
    if n_skip:
        log(f"[run] 跳过小文件/附属文件 {n_skip} 个（--skip-ext / --skip-below，不调用 115）")
    todo = select_todo(con, args.retry_errors, args.retry_not_instant, args.limit)
    log(f"[run] 待处理 {len(todo)} 个 -> 115 cid={args.dst_cid} path='{args.dst_path}' "
        f"rate={args.rate}/s workers={args.workers}")
    if not todo:
        return 0

    try:
        client = load_client(Path(args.cookie))
    except FatalError as e:
        log(f"[run] {e}")
        return 1
    limiter, pause = RateLimiter(args.rate), Pause()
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
        try:
            st, msg, pc, info = rapid_one(client, limiter, pause, reader, path, size, h, args.dst_cid, args.dst_path)
        except FatalError as e:
            fatal.append(str(e))
            stop.set()
            return path, None, "", None, None
        except Exception as e:  # noqa: BLE001
            st, msg, pc = "error", f"{type(e).__name__}: {e}"[:500], None
            info = {"upload_init": build_payload(path, size, h, args.dst_cid, args.dst_path)}
        return path, st, msg, pc, info

    done = 0
    rlog = RapidLog(con)
    try:
        with ThreadPoolExecutor(args.workers) as ex:
            for fut in as_completed([ex.submit(work, r) for r in todo]):
                path, st, msg, pc, info = fut.result()
                if st is None:
                    continue
                done += 1
                con.execute("UPDATE files SET status=?,msg=?,pickcode=?,tries=tries+1,updated=? WHERE path=?",
                            (st, msg, pc, time.time(), path))
                rlog.write(path, st, msg, pc, info)
                counts[st] = counts.get(st, 0) + 1
                consec_err = consec_err + 1 if st == "error" else 0
                if st != "ok" or args.verbose:
                    log(f"[{st}] {path} {msg}")
                if done % 20 == 0:
                    log(f"[run] {done}/{len(todo)} {counts} {done / max(time.time() - t0, 1e-6):.2f} 个/s")
                if consec_err >= args.max_consec_errors and not stop.is_set():
                    log(f"[run] 连续 {consec_err} 个错误，停止")
                    stop.set()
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
    for st in ("ok", "not_instant", "error", "no_hash", "skipped"):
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


def html_grab(text: str, name: str):
    key = f"const {name} = "
    i = text.find(key)
    if i < 0:
        raise ValueError(f"HTML 中找不到 `{key}`")
    obj, _ = json.JSONDecoder().raw_decode(text, i + len(key))
    return obj, i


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
    text = src.read_text(encoding="utf-8")
    try:
        nodes, _ = html_grab(text, "NODES")
        R, targets, stats = build_rapid_map(nodes, load_rapid_records(dbs))
        html = render_rapid_html(text, R, targets, args.dst_cid)
    except ValueError as e:
        log(f"[html] {e}")
        return 1
    out.write_text(html, encoding="utf-8")
    log(f"[html] 状态库 {len(dbs)} 个，记录 {stats['records']}（按路径 {stats['by_path']}，按 SHA1 {stats['by_sha1']}，"
        f"未对应 {stats['unmatched']}），带记录文件 {stats['files_with_record']} -> {out}")
    return 0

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

    p = sub.add_parser("run", help="执行秒传")
    common(p)
    p.add_argument("--dst-cid", type=int, default=0, help="115 目标目录 ID（默认 0 = 根目录）")
    p.add_argument("--dst-path", default="", help="dst-cid 下的相对路径，不存在会自动创建")
    p.add_argument("--cookie", default=str(DEFAULT_COOKIE),
                   help=f"115 cookie 文件（默认 {DEFAULT_COOKIE}，可用环境变量 GD115_COOKIE）")
    p.add_argument("--rate", type=float, default=3.0, help=f"115 调用上限，次/秒（默认 3，最大 {MAX_RATE:g}）")
    p.add_argument("--workers", type=int, default=4, help="并发数（默认 4）")
    p.add_argument("--limit", type=int, default=0, help="本次最多处理 N 个，试跑用")
    p.add_argument("--retry-errors", action="store_true", help="重试之前出错的文件")
    p.add_argument("--retry-not-instant", action="store_true", help="重试之前不能秒传的文件")
    p.add_argument("--max-consec-errors", type=int, default=20, help="连续出错多少个就停止（默认 20）")
    p.add_argument("--skip-ext", default=DEFAULT_SKIP_EXT,
                   help=f"直接跳过的扩展名，逗号分隔（默认 {DEFAULT_SKIP_EXT}；传空串关闭）")
    p.add_argument("--skip-below", default="1M", help="小于该大小的文件直接跳过（默认 1M；0 关闭）")
    p.add_argument("-v", "--verbose", action="store_true", help="成功的文件也逐条打印")
    p.set_defaults(func=cmd_run)

    p = sub.add_parser("report", help="打印统计并导出 CSV")
    common(p)
    p.add_argument("--out", default="", help="CSV 输出目录（默认与状态库同名的目录）")
    p.set_defaults(func=cmd_report)

    p = sub.add_parser("html", help="给目录清单 HTML 加“一键复制完整秒传参数”按钮")
    p.add_argument("--in", dest="input", required=True, help="输入 HTML（内嵌 const NODES 的目录清单）")
    p.add_argument("--out", default="", help="输出 HTML（默认 <输入名>.rapid.html）")
    p.add_argument("--db", action="append", default=[], help="状态库，可重复；默认 --state-dir 下全部 *.db")
    p.add_argument("--state-dir", default=str(DEFAULT_STATE_DIR), help=f"状态目录（默认 {DEFAULT_STATE_DIR}）")
    p.add_argument("--dst-cid", type=int, default=None,
                   help="未跑文件复制时补上的 115 目标目录 ID（path 取清单中的目录路径）")
    p.set_defaults(func=cmd_html)
    return ap


def main(argv: list[str] | None = None) -> int:
    ap = build_parser()
    args = ap.parse_args(argv)
    if args.cmd == "run":
        if not 0 < args.rate <= MAX_RATE:
            ap.error(f"--rate 必须在 (0, {MAX_RATE:g}] 之间")
        if args.workers < 1:
            ap.error("--workers 至少为 1")
        try:
            parse_size(args.skip_below)
        except ValueError as e:
            ap.error(f"--skip-below：{e}")
    if args.cmd in ("scan", "run") and not shutil.which("rclone"):
        ap.error("找不到 rclone，请先安装并加入 PATH")
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
