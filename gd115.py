#!/usr/bin/env python3
"""gdrive-115-rapid: Google Drive -> 115 只走秒传，不能秒传的不上传，记录后跳过。

子命令:
  scan    一次性拉取 Google 源目录全量清单（路径/大小/SHA1），写入本地 SQLite 快照
  run     按快照逐个向 115 发起秒传；二次校验只按范围读取 Google 上的少量字节
  report  打印统计，并导出 ok / not_instant / error / no_hash 四个 CSV

示例:
  gd115.py scan   --src "https://drive.google.com/drive/folders/<ID>"
  gd115.py run    --src "<ID>" --dst-path "备份/剧集" --limit 20
  gd115.py report --src "<ID>"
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
  status TEXT,            -- NULL=待处理 ok/not_instant/no_hash/error
  msg TEXT,
  pickcode TEXT,
  tries INTEGER DEFAULT 0,
  updated REAL
);
CREATE INDEX IF NOT EXISTS idx_status ON files(status);
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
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


def rapid_one(client, limiter: RateLimiter, pause: Pause, reader,
              path: str, size: int, sha1: str, pid: int, dst_path: str) -> tuple[str, str, str | None]:
    """对单个文件发起秒传，返回 (status, msg, pickcode)。绝不发起真实上传。

    115 initupload 返回 status: 2=秒传成功；7=需要二次校验（sign_check 给出字节范围）；1=需要真实上传。
    """
    rel_dir, _, name = path.rpartition("/")
    dirname = "/".join(p for p in (dst_path.strip("/"), rel_dir) if p)
    payload = {"filename": name, "fileid": sha1.upper(), "filesize": size,
               "target": f"U_1_{pid}", "path": dirname}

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
        data = reader.read(path, resp["sign_check"])
        t.append(time.monotonic())
        payload["sign_key"] = resp["sign_key"]
        payload["sign_val"] = sha1_hash(data).hexdigest().upper()
        resp = call()
        t.append(time.monotonic())
        status = resp.get("status")
    timing = "t=" + "/".join(f"{b - a:.1f}" for a, b in zip(t, t[1:]))
    text = str(resp.get("statusmsg") or resp.get("error") or resp.get("message") or "")
    if status == 2:
        return "ok", timing, resp.get("pickcode")
    if status == 1:
        return "not_instant", f"需要真实上传，已放弃 {timing}", None
    detail = f"status={status} code={resp.get('statuscode')} {text} {timing}".strip()
    if RISK_PAT.search(text) or resp.get("statuscode") == 405:
        pause.hit(60)
        return "error", f"risk: {detail}", None
    if LOGIN_PAT.search(text):
        raise FatalError(f"115 登录失效：{detail}")
    return "error", detail, None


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
            return row[0], None, "", None
        path, size, h = row
        try:
            st, msg, pc = rapid_one(client, limiter, pause, reader, path, size, h, args.dst_cid, args.dst_path)
        except FatalError as e:
            fatal.append(str(e))
            stop.set()
            return path, None, "", None
        except Exception as e:  # noqa: BLE001
            st, msg, pc = "error", f"{type(e).__name__}: {e}"[:500], None
        return path, st, msg, pc

    done = 0
    try:
        with ThreadPoolExecutor(args.workers) as ex:
            for fut in as_completed([ex.submit(work, r) for r in todo]):
                path, st, msg, pc = fut.result()
                if st is None:
                    continue
                done += 1
                con.execute("UPDATE files SET status=?,msg=?,pickcode=?,tries=tries+1,updated=? WHERE path=?",
                            (st, msg, pc, time.time(), path))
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
    for st in ("ok", "not_instant", "error", "no_hash"):
        with (out_dir / f"{st}.csv").open("w", newline="", encoding="utf-8-sig") as f:
            w = csv.writer(f)
            w.writerow(["path", "size", "sha1", "msg", "pickcode", "updated"])
            w.writerows(con.execute(
                "SELECT path,size,sha1,msg,pickcode,datetime(updated,'unixepoch','localtime') "
                "FROM files WHERE status=? ORDER BY path", (st,)))
    log(f"CSV -> {out_dir}")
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
    p.add_argument("-v", "--verbose", action="store_true", help="成功的文件也逐条打印")
    p.set_defaults(func=cmd_run)

    p = sub.add_parser("report", help="打印统计并导出 CSV")
    common(p)
    p.add_argument("--out", default="", help="CSV 输出目录（默认与状态库同名的目录）")
    p.set_defaults(func=cmd_report)
    return ap


def main(argv: list[str] | None = None) -> int:
    ap = build_parser()
    args = ap.parse_args(argv)
    if args.cmd == "run":
        if not 0 < args.rate <= MAX_RATE:
            ap.error(f"--rate 必须在 (0, {MAX_RATE:g}] 之间")
        if args.workers < 1:
            ap.error("--workers 至少为 1")
    if args.cmd in ("scan", "run") and not shutil.which("rclone"):
        ap.error("找不到 rclone，请先安装并加入 PATH")
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
