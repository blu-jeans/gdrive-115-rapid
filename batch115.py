#!/usr/bin/env python3
"""115 批量文件操作封装（基于 p115client 0.0.9.7.8.3）。

提供高效率且安全受控的 115 原生批量接口，替代逐个 FUSE/单文件 API 操作：
- fs_makedirs_app: 一次调用建好整条多级路径，已存在时幂等返回原 cid（替代 fs_dir_getid，避开 405 拦截）
- fs_move_check_conflict + fs_move: 移动前批量查重防覆盖，单批最多 50,000 个同目标目录移动，强制串行 + 目标 cid 校验防悬空节点
- fs_rename: 跨目录全局攒批（默认每批 1,000 个）批量改名，带扩展名防截断校验
- fs_delete: 强制串行批量删除（与移动/回收站操作共用串行互斥锁）

显式不使用：
- tool.batch_mkdir（只是并发调单目录创建，会突破 115 每秒 3 次限速）
- fs_rename_set_names / fs_rename_reset_names（网页模拟接口，fs_rename 已足够）
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import threading
import time
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

RISK_PAT = re.compile(r"频繁|过快|稍后|风控|too many|rate limit", re.I)
LOGIN_PAT = re.compile(r"登录|login|cookie", re.I)

# 与 p115client.const.SSOENT_TO_APP 对齐，用于从 UID=<uid>_<ssoent>_<ts> 自动识别设备端
SSOENT_TO_APP: dict[str, str] = {
    "S1": "harmony",
    "R2": "alipaymini",
    "R1": "wechatmini",
    "P3": "os_linux",
    "P2": "os_mac",
    "P1": "os_windows",
    "O1": "qipad",
    "N1": "qios",
    "M1": "qandroid",
    "I2": "apple_tv",
    "I1": "tv",
    "H3": "115ipad",
    "H2": "bipad",
    "H1": "ipad",
    "F3": "115android",
    "F2": "bandroid",
    "F1": "android",
    "D3": "115ios",
    "D2": "bios",
    "D1": "ios",
    "A1": "web",
}
APP_TO_SSOENT: dict[str, str] = {v: k for k, v in SSOENT_TO_APP.items()}
APP_TO_SSOENT["desktop"] = "A1"

UID_COOKIE_RE = re.compile(r"(?:^|;\s*)UID=([^;\s]+)", re.I)

MAX_MKDIR_DEPTH = 25
MAX_MOVE_BATCH = 50_000
DEFAULT_MOVE_BATCH = 50_000
DEFAULT_CONFLICT_BATCH = 5_000
DEFAULT_RENAME_BATCH = 1_000
MAX_RENAME_BATCH = 1_000
# 实测 115 跨目录批量删除每批 200 个约 5~6s 最稳（1000 个容易触发 30s 超时）
DEFAULT_DELETE_BATCH = 200

VALID_CONFLICT_ACTIONS = ("skip", "abort", "keep_both", "merge", "replace")
NATIVE_CONFLICT_POLICIES = ("keep_both", "merge", "replace")


class BatchError(RuntimeError):
    """115 批量操作业务错误。"""


class BatchFatalError(BatchError):
    """需要立即停止任务的致命错误（如 cookie 失效 / 登录过期）。"""


class BatchConflictError(BatchError):
    """移动前检测到目标目录存在同名冲突且策略为 abort。"""

    def __init__(self, message: str, conflict_fids: set[str] | None = None, conflict_items: list[dict] | None = None):
        super().__init__(message)
        self.conflict_fids = set(conflict_fids or ())
        self.conflict_items = list(conflict_items or ())


def normalize_115_path(path: str) -> str:
    """规范化 115 相对路径：统一斜杠、去首尾斜杠、折叠重复斜杠。"""
    cleaned = str(path or "").replace("\\", "/").strip()
    parts = [p.strip() for p in cleaned.split("/") if p.strip()]
    return "/".join(parts)


def dedupe_ids(fids: Iterable[int | str]) -> list[str]:
    """保持顺序去重文件/目录 ID，过滤空值。"""
    out: list[str] = []
    seen: set[str] = set()
    for raw in fids:
        if raw is None:
            continue
        s = str(raw).strip()
        if not s or s in seen:
            continue
        seen.add(s)
        out.append(s)
    return out


def chunked(items: list[Any], size: int) -> Iterable[list[Any]]:
    step = max(1, int(size))
    for i in range(0, len(items), step):
        yield items[i:i + step]


def extract_file_ext(name: str) -> str:
    """提取文件扩展名（含点号，如 '.mkv'）；隐藏文件如 '.gitignore' 或无点号返回空串。"""
    base = str(name or "").strip()
    if not base or "." not in base:
        return ""
    stem, _, ext = base.rpartition(".")
    if not stem or not ext:
        return ""
    return f".{ext}"


def extract_dir_cid(resp: Any) -> int | None:
    """兼容提取 fs_makedirs_app / fs_mkdir 返回的目录 cid。"""
    if not isinstance(resp, dict):
        return None
    for key in ("cid", "category_id", "file_id", "id"):
        val = resp.get(key)
        if val is not None and str(val).isdigit() and int(val) > 0:
            return int(val)
    data = resp.get("data")
    if isinstance(data, dict):
        for key in ("cid", "category_id", "file_id", "id"):
            val = data.get(key)
            if val is not None and str(val).isdigit() and int(val) > 0:
                return int(val)
    return None


def parse_conflict_response(resp: Any) -> tuple[bool, set[str], list[dict]]:
    """兼容解析 fs_move_check_conflict 的返回结构，提取冲突状态与冲突 fid 集合。"""
    if not isinstance(resp, dict):
        return False, set(), []

    conflict_items: list[dict] = []
    conflict_fids: set[str] = set()
    explicit_flag = False

    def ingest_items(seq: Any) -> None:
        if not isinstance(seq, list):
            return
        for it in seq:
            if isinstance(it, dict):
                conflict_items.append(it)
                for k in ("fid", "file_id", "move_fid", "src_fid", "id", "cid"):
                    v = it.get(k)
                    if v is not None and str(v).strip():
                        conflict_fids.add(str(v).strip())
                        break
            elif it is not None and str(it).strip():
                conflict_fids.add(str(it).strip())
                conflict_items.append({"id": str(it).strip()})

    data = resp.get("data")
    if isinstance(data, list):
        ingest_items(data)
    elif isinstance(data, dict):
        for flag_key in ("has_conflict", "is_conflict", "conflict", "exists"):
            v = data.get(flag_key)
            if isinstance(v, bool) and v:
                explicit_flag = True
            elif isinstance(v, int) and v > 0:
                explicit_flag = True
        for count_key in ("conflict_count", "count", "total"):
            v = data.get(count_key)
            if isinstance(v, int) and v > 0:
                explicit_flag = True
        for list_key in ("list", "conflicts", "conflict_list", "items", "files", "data"):
            if isinstance(data.get(list_key), list):
                ingest_items(data[list_key])
        if not conflict_items and any(k in data for k in ("fid", "file_id", "move_fid")):
            ingest_items([data])

    for top_list in ("conflicts", "conflict_list", "list"):
        if isinstance(resp.get(top_list), list):
            ingest_items(resp[top_list])
    for top_flag in ("has_conflict", "is_conflict"):
        if resp.get(top_flag) is True:
            explicit_flag = True

    has_conflict = bool(conflict_items or conflict_fids or explicit_flag)
    return has_conflict, conflict_fids, conflict_items


def parse_cookie_meta(cookie_str: str) -> tuple[str | None, str | None, str | None]:
    """从 115 cookie 字符串的 UID=<uid>_<ssoent>_<ts> 解析 (user_id, ssoent, app)。"""
    m = UID_COOKIE_RE.search(cookie_str or "")
    if not m:
        return None, None, None
    parts = m.group(1).split("_")
    uid = parts[0] if parts and parts[0].isdigit() else None
    ssoent = parts[1].upper() if len(parts) >= 2 and parts[1] else None
    app = SSOENT_TO_APP.get(ssoent) if ssoent else None
    return uid, ssoent, app


def write_cookie_atomic(path: Path, cookie_str: str) -> None:
    """以 0600 权限原子写入 cookie 文件（先写临时文件再替换，避免中途崩溃损坏原文件）。"""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}.{threading.get_ident()}")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(cookie_str.strip())
        try:
            os.chmod(tmp, 0o600)
        except OSError:
            pass
        os.replace(tmp, path)
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
    except Exception:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def _extract_cookie_str(client_obj: Any) -> str:
    """从 P115Client 实例（或 dict/str）提取标准 '; ' 分隔 cookie 字符串。"""
    if isinstance(client_obj, str):
        return client_obj.strip()
    if isinstance(client_obj, Mapping):
        return "; ".join(f"{k}={v}" for k, v in client_obj.items() if v is not None)
    cs = getattr(client_obj, "cookies_str", None)
    if isinstance(cs, str) and cs.strip():
        return cs.strip()
    cookies = getattr(client_obj, "cookies", None)
    if isinstance(cookies, Mapping):
        return "; ".join(f"{k}={v}" for k, v in cookies.items() if v is not None)
    return ""


class CookieReloginManager:
    """115 双 Cookie 无人值守自动重登管理器（基于 p115client.login_another_app）。

    思路（来自 p115client 官方建议）：
    - 母 cookie（auth_cookie_path）：绑定一个闲置设备端（如 qipad / harmony），几乎不发业务请求，极稳；
    - 工作 cookie（work_cookie_path）：绑定另一个设备端（如 wechatmini / os_linux），负责秒传/批量操作；
    - 当工作 cookie 失效时，用母 cookie 调用 login_another_app(app=工作端) 无感签发新工作 cookie，
      原子回写到 work_cookie_path（权限 0600），多线程共享同一把锁与 generation 去重，避免并发风暴。

    安全铁律：
    1. 母 cookie 与目标工作端绝不能是同一个 ssoent 设备端（否则 115 会在 60 秒内把母 cookie 自己挤下线）；
    2. 若两者均含 UID，必须属于同一个 115 账号（防大号/小号串写）；
    3. 带冷却窗口（默认 60s），冷却期内重复失效立即报致命错误，杜绝死循环。
    """

    def __init__(
        self,
        work_cookie_path: Path,
        auth_cookie_path: Path,
        *,
        target_app: str = "",
        client_factory=None,
        limiter=None,
        pause=None,
        fatal_cls: type[Exception] = BatchFatalError,
        cooldown_seconds: float = 60.0,
        clock=time.monotonic,
        logger=None,
    ):
        self.work_cookie_path = Path(work_cookie_path)
        self.auth_cookie_path = Path(auth_cookie_path)
        self.explicit_target_app = (target_app or "").strip().lower()
        self.client_factory = client_factory
        self.limiter = limiter if limiter is not None else _NoopLimiter()
        self.pause = pause if pause is not None else _NoopPause()
        self.fatal_cls = fatal_cls
        self.cooldown_seconds = float(cooldown_seconds)
        self.clock = clock
        self.logger = logger

        self._lock = threading.Lock()
        self.generation: int = 0
        self._last_relogin_at: float = -1e9
        self.relogin_count: int = 0

    def _log(self, msg: str) -> None:
        if self.logger:
            self.logger(msg)

    def _make_client(self, cookie_str: str):
        if self.client_factory is not None:
            return self.client_factory(cookie_str)
        from p115client import P115Client
        return P115Client(cookie_str)

    def _resolve_and_validate(self, work_cookie_str: str, auth_cookie_str: str) -> tuple[str, str]:
        auth_uid, auth_sso, auth_app = parse_cookie_meta(auth_cookie_str)
        work_uid, work_sso, work_app = parse_cookie_meta(work_cookie_str)

        if auth_uid and work_uid and auth_uid != work_uid:
            raise self.fatal_cls(
                f"母 cookie (uid={auth_uid}) 与工作 cookie (uid={work_uid}) 不属于同一 115 账号，拒绝自动重登"
            )

        target_app = self.explicit_target_app or work_app or ""
        if not target_app:
            raise self.fatal_cls(
                "无法从工作 cookie 自动识别设备端，请通过 --relogin-app 显式指定（如 wechatmini / os_linux）"
            )

        target_sso = APP_TO_SSOENT.get(target_app)
        if (auth_app and target_app == auth_app) or (auth_sso and target_sso and auth_sso == target_sso):
            raise self.fatal_cls(
                f"母 cookie 设备端 ({auth_app or auth_sso}) 与目标工作端 ({target_app}) 相同！"
                f"同端签发会在 60 秒内把母 cookie 挤下线，请用不同 --app 分别扫码"
            )
        return target_app, (auth_app or auth_sso or "unknown")

    def relogin(self, work_client=None, *, seen_generation: int | None = None, reason: str = "") -> tuple[Any, str]:
        """线程安全地使用母 cookie 为工作端签发新 cookie 并原子写回磁盘。

        返回 (更新后的 work_client, 新 cookie 字符串)。
        """
        with self._lock:
            if seen_generation is not None and self.generation > seen_generation:
                # 已被其他并发线程刚刷新完成，直接复用新 cookie
                fresh_str = self.work_cookie_path.read_text(encoding="utf-8").strip() if self.work_cookie_path.exists() else ""
                if work_client is not None and fresh_str and hasattr(work_client, "update_cookies"):
                    work_client.update_cookies(fresh_str)
                return work_client, fresh_str

            now = self.clock()
            if self.relogin_count > 0 and (now - self._last_relogin_at) < self.cooldown_seconds:
                raise self.fatal_cls(
                    f"115 自动重登触发过于频繁（距上次仅 {now - self._last_relogin_at:.1f}s < {self.cooldown_seconds:.0f}s），"
                    f"已立即停止以防死循环（原因：{reason}）"
                )

            if not self.auth_cookie_path.exists():
                raise self.fatal_cls(f"找不到母 cookie 文件：{self.auth_cookie_path}")
            auth_cookie_str = self.auth_cookie_path.read_text(encoding="utf-8").strip()
            if not auth_cookie_str:
                raise self.fatal_cls(f"母 cookie 文件为空：{self.auth_cookie_path}")

            work_cookie_str = ""
            if work_client is not None:
                work_cookie_str = _extract_cookie_str(work_client)
            if not work_cookie_str and self.work_cookie_path.exists():
                work_cookie_str = self.work_cookie_path.read_text(encoding="utf-8").strip()

            target_app, auth_app_lbl = self._resolve_and_validate(work_cookie_str, auth_cookie_str)
            self._log(f"[relogin] 检测到工作 cookie 失效（{reason or 'login expired'}），正通过母 cookie ({auth_app_lbl}) 自动签发 {target_app}…")

            auth_client = self._make_client(auth_cookie_str)
            if not hasattr(auth_client, "login_another_app"):
                raise self.fatal_cls("当前 p115client 实例不支持 login_another_app")

            self.pause.wait()
            self.limiter.wait()
            try:
                if work_client is not None:
                    new_client = auth_client.login_another_app(app=target_app, replace=work_client)
                else:
                    new_client = auth_client.login_another_app(app=target_app, replace=False)
            except Exception as e:  # noqa: BLE001
                raise self.fatal_cls(f"母 cookie 自动签发 {target_app} 失败（请检查母 cookie 是否过期）：{type(e).__name__}: {e}") from e

            new_cookie_str = _extract_cookie_str(new_client)
            if not new_cookie_str:
                raise self.fatal_cls(f"login_another_app(app={target_app}) 未返回有效 cookie")

            # 校验新 cookie 可用并原子落盘（0600 权限）
            try:
                _ = new_client.user_id, new_client.user_key
            except Exception as e:  # noqa: BLE001
                raise self.fatal_cls(f"新签发的 {target_app} cookie 校验失败：{type(e).__name__}: {e}") from e

            write_cookie_atomic(self.work_cookie_path, new_cookie_str)
            self.generation += 1
            self.relogin_count += 1
            self._last_relogin_at = self.clock()
            self._log(f"[relogin] 自动重登成功！已签发新 {target_app} cookie 并原子保存至 {self.work_cookie_path} (gen={self.generation})")
            return new_client, new_cookie_str


class CD2CacheSync:
    """可选的 CloudDrive2 dir_cache.sqlite 后置回写同步器（默认关闭，仅传 --cd2-db 时启用）。

    设计原则：
    - 仅在 115 原生批量 API 实际执行成功后回写，绝不超前修改本地缓存；
    - 严格按 api_name LIKE '115%' 且 api_user=<115 user_id> 隔离账号，多 115 账号同库互不干扰；
    - 全部使用 SQLite WAL 短事务（timeout=30s），不锁死正在运行的 CloudDrive2 服务；
    - 目录删除/改名/移动时自动级联维护 cached_item 子树路径，避免孤儿目录残留。
    """

    def __init__(
        self,
        db_path: Path | str,
        *,
        api_user: str = "",
        timeout: float = 30.0,
        logger=None,
    ):
        self.db_path = Path(db_path)
        self.api_user = str(api_user or "").strip()
        self.timeout = float(timeout)
        self.logger = logger
        self._lock = threading.Lock()

    def _log(self, msg: str) -> None:
        if self.logger:
            self.logger(msg)

    def _user_clause(self) -> tuple[str, tuple[Any, ...]]:
        if self.api_user:
            return "api_name LIKE '115%' AND api_user = ?", (self.api_user,)
        return "api_name LIKE '115%'", ()

    def _connect(self) -> sqlite3.Connection:
        con = sqlite3.connect(str(self.db_path), timeout=self.timeout)
        con.execute(f"PRAGMA busy_timeout = {int(self.timeout * 1000)}")
        return con

    @staticmethod
    def _join_cd2_path(parent_path: str, name: str) -> str:
        base = (parent_path or "").rstrip("/")
        return f"{base}/{name}" if base else f"/{name}"

    def _delete_dir_subtrees(self, con: sqlite3.Connection, dir_paths: list[str], u_sql: str, u_args: tuple) -> tuple[int, int]:
        removed_files = 0
        removed_dirs = 0
        for dpath in dir_paths:
            norm = dpath.rstrip("/")
            if not norm or norm == "/":
                continue
            like_pat = norm + "/%"
            cids = [
                r[0]
                for r in con.execute(
                    "SELECT id FROM cached_item WHERE path = ? OR path LIKE ?",
                    (norm, like_pat),
                ).fetchall()
            ]
            if not cids:
                continue
            for part in chunked(cids, 400):
                ph = ",".join("?" * len(part))
                sub_fids = [
                    r[0]
                    for r in con.execute(
                        f"SELECT id FROM files WHERE parent_id IN ({ph}) AND {u_sql}",
                        (*part, *u_args),
                    ).fetchall()
                ]
                cur = con.execute(
                    f"DELETE FROM files WHERE parent_id IN ({ph}) AND {u_sql}",
                    (*part, *u_args),
                )
                removed_files += cur.rowcount
                for fp in chunked(sub_fids, 400):
                    fph = ",".join("?" * len(fp))
                    con.execute(
                        f"DELETE FROM entry_properties WHERE file_id IN ({fph}) AND {u_sql}",
                        (*fp, *u_args),
                    )
                cur_d = con.execute(f"DELETE FROM cached_item WHERE id IN ({ph})", part)
                removed_dirs += cur_d.rowcount
        return removed_files, removed_dirs

    def _rewrite_dir_path(self, con: sqlite3.Connection, old_path: str, new_path: str) -> int:
        old_norm = old_path.rstrip("/")
        new_norm = new_path.rstrip("/")
        if not old_norm or not new_norm or old_norm == new_norm or old_norm == "/":
            return 0
        # 避免目标路径已存在引发 UNIQUE 冲突：先删掉冲突目标的旧子树
        con.execute("DELETE FROM cached_item WHERE path = ? OR path LIKE ?", (new_norm, new_norm + "/%"))
        cur1 = con.execute("UPDATE cached_item SET path = ? WHERE path = ?", (new_norm, old_norm))
        prefix_len = len(old_norm) + 1
        cur2 = con.execute(
            "UPDATE cached_item SET path = ? || SUBSTR(path, ?) WHERE path LIKE ?",
            (new_norm, prefix_len, old_norm + "/%"),
        )
        return cur1.rowcount + cur2.rowcount

    def _resolve_dst_dir(self, con: sqlite3.Connection, dst_cid: int | str, u_sql: str, u_args: tuple) -> tuple[int | None, str | None]:
        dst_str = str(dst_cid).strip()
        if dst_str == "0":
            row = con.execute(
                f"""
                SELECT ci.id, ci.path FROM cached_item ci
                WHERE EXISTS (SELECT 1 FROM files f WHERE f.parent_id = ci.id AND {u_sql})
                ORDER BY LENGTH(ci.path) ASC LIMIT 1
                """,
                u_args,
            ).fetchone()
            return (int(row[0]), str(row[1])) if row else (None, None)

        row = con.execute(
            f"""
            SELECT f.name, ci.path
            FROM files f JOIN cached_item ci ON f.parent_id = ci.id
            WHERE f.id = ? AND f.file_type = 3 AND {u_sql}
            LIMIT 1
            """,
            (str(dst_cid), *u_args),
        ).fetchone()
        if not row:
            return None, None
        full_path = self._join_cd2_path(row[1], row[0])
        ci = con.execute("SELECT id, path FROM cached_item WHERE path = ?", (full_path,)).fetchone()
        return (int(ci[0]), str(ci[1])) if ci else (None, full_path)

    def sync_delete(self, fids: Iterable[int | str]) -> dict[str, int]:
        ids = dedupe_ids(fids)
        if not ids or not self.db_path.exists():
            return {"files_deleted": 0, "props_deleted": 0, "dirs_deleted": 0}
        u_sql, u_args = self._user_clause()
        files_del = props_del = dirs_del = 0
        with self._lock:
            con = self._connect()
            try:
                for part in chunked(ids, 400):
                    ph = ",".join("?" * len(part))
                    dir_rows = con.execute(
                        f"""
                        SELECT ci.path, f.name
                        FROM files f JOIN cached_item ci ON f.parent_id = ci.id
                        WHERE f.id IN ({ph}) AND f.file_type = 3 AND {u_sql}
                        """,
                        (*part, *u_args),
                    ).fetchall()
                    dir_paths = [self._join_cd2_path(p, n) for p, n in dir_rows]
                    if dir_paths:
                        sub_f, sub_d = self._delete_dir_subtrees(con, dir_paths, u_sql, u_args)
                        files_del += sub_f
                        dirs_del += sub_d
                    c1 = con.execute(f"DELETE FROM files WHERE id IN ({ph}) AND {u_sql}", (*part, *u_args))
                    c2 = con.execute(f"DELETE FROM entry_properties WHERE file_id IN ({ph}) AND {u_sql}", (*part, *u_args))
                    files_del += c1.rowcount
                    props_del += c2.rowcount
                    con.commit()
            finally:
                con.close()
        return {"files_deleted": files_del, "props_deleted": props_del, "dirs_deleted": dirs_del}

    def sync_rename(self, pairs: Iterable[tuple[int | str, str]]) -> dict[str, int]:
        items = [(str(fid).strip(), str(name)) for fid, name in pairs if str(fid).strip()]
        if not items or not self.db_path.exists():
            return {"files_renamed": 0, "dirs_updated": 0}
        u_sql, u_args = self._user_clause()
        files_upd = dirs_upd = 0
        with self._lock:
            con = self._connect()
            try:
                for part in chunked(items, 200):
                    for fid, new_name in part:
                        row = con.execute(
                            f"""
                            SELECT f.name, f.file_type, ci.path
                            FROM files f JOIN cached_item ci ON f.parent_id = ci.id
                            WHERE f.id = ? AND {u_sql}
                            LIMIT 1
                            """,
                            (fid, *u_args),
                        ).fetchone()
                        if not row:
                            continue
                        old_name, ftype, parent_path = row[0], int(row[1]), row[2]
                        cur = con.execute(
                            f"UPDATE files SET name = ?, original_name = ? WHERE id = ? AND {u_sql}",
                            (new_name, new_name, fid, *u_args),
                        )
                        files_upd += cur.rowcount
                        if ftype == 3 and old_name != new_name:
                            old_dir = self._join_cd2_path(parent_path, old_name)
                            new_dir = self._join_cd2_path(parent_path, new_name)
                            dirs_upd += self._rewrite_dir_path(con, old_dir, new_dir)
                    con.commit()
            finally:
                con.close()
        return {"files_renamed": files_upd, "dirs_updated": dirs_upd}

    def sync_move(self, fids: Iterable[int | str], dst_cid: int | str) -> dict[str, int]:
        ids = dedupe_ids(fids)
        if not ids or not self.db_path.exists():
            return {"files_moved": 0, "files_evicted": 0, "dirs_updated": 0}
        u_sql, u_args = self._user_clause()
        files_moved = files_evicted = dirs_upd = 0
        with self._lock:
            con = self._connect()
            try:
                dst_pid, dst_path = self._resolve_dst_dir(con, dst_cid, u_sql, u_args)
                if dst_pid is None or not dst_path:
                    # 目标目录尚未进 CD2 缓存：仅清理源目录旧缓存，避免伪造无效 parent_id
                    con.close()
                    res = self.sync_delete(ids)
                    return {"files_moved": 0, "files_evicted": res["files_deleted"], "dirs_updated": res["dirs_deleted"]}

                for part in chunked(ids, 400):
                    ph = ",".join("?" * len(part))
                    dir_rows = con.execute(
                        f"""
                        SELECT f.name, ci.path
                        FROM files f JOIN cached_item ci ON f.parent_id = ci.id
                        WHERE f.id IN ({ph}) AND f.file_type = 3 AND {u_sql}
                        """,
                        (*part, *u_args),
                    ).fetchall()
                    cur = con.execute(
                        f"UPDATE files SET parent_id = ? WHERE id IN ({ph}) AND {u_sql}",
                        (dst_pid, *part, *u_args),
                    )
                    files_moved += cur.rowcount
                    for dname, old_parent_path in dir_rows:
                        old_dir = self._join_cd2_path(old_parent_path, dname)
                        new_dir = self._join_cd2_path(dst_path, dname)
                        dirs_upd += self._rewrite_dir_path(con, old_dir, new_dir)
                    con.commit()
            finally:
                try:
                    con.close()
                except Exception:  # noqa: BLE001
                    pass
        return {"files_moved": files_moved, "files_evicted": files_evicted, "dirs_updated": dirs_upd}


class _NoopLimiter:
    def wait(self) -> None:
        return None


class _NoopPause:
    def wait(self) -> None:
        return None

    def hit(self, _seconds: float) -> None:
        return None


class P115BatchOps:
    """115 批量 API 安全封装器。

    - 所有 API 调用均过全局 limiter（<= 3~5 次/秒）与 pause（遇风控自动暂停 60s）
    - fs_move / fs_delete 共用 serial_lock 强制串行（115 严禁并发移动或并发删除）
    - fs_makedirs_app 带线程安全内存缓存，同目录仅调一次 115，幂等返回 cid
    - 可选绑定 CookieReloginManager：遇登录失效时用母 cookie 自动无感重登并重试
    """

    def __init__(
        self,
        client,
        limiter=None,
        pause=None,
        *,
        serial_lock: threading.Lock | None = None,
        fatal_cls: type[Exception] = BatchFatalError,
        relogin_mgr: CookieReloginManager | None = None,
        cd2_sync: CD2CacheSync | None = None,
        retries: int = 3,
        sleep=time.sleep,
        risk_pause_seconds: float = 60.0,
        logger=None,
    ):
        self.client = client
        self.limiter = limiter if limiter is not None else _NoopLimiter()
        self.pause = pause if pause is not None else _NoopPause()
        self.serial_lock = serial_lock if serial_lock is not None else threading.Lock()
        self.fatal_cls = fatal_cls
        self.relogin_mgr = relogin_mgr
        self.cd2_sync = cd2_sync
        self.retries = max(1, int(retries))
        self.sleep = sleep
        self.risk_pause_seconds = risk_pause_seconds
        self.logger = logger

        self._dir_lock = threading.Lock()
        self.dir_cache: dict[tuple[int, str], int] = {}
        self._known_cids: set[int] = {0}

    def clear_dir_cache(self) -> None:
        """清空本地目录 cid 缓存（例如空间清理删除测试目录后调用，防止命中过期 cid）。"""
        with self._dir_lock:
            self.dir_cache.clear()
            self._known_cids = {0}

    def _try_relogin(self, seen_gen: int, reason: str) -> bool:
        if self.relogin_mgr is None:
            return False
        new_client, _ = self.relogin_mgr.relogin(self.client, seen_generation=seen_gen, reason=reason)
        if new_client is not None:
            self.client = new_client
        return True

    def _call(self, op_name: str, fn, *args, **kwargs) -> dict:
        last_err: Exception | None = None
        fn_name = getattr(fn, "__name__", "")
        relogged = False
        for attempt in range(self.retries + 1):
            seen_gen = self.relogin_mgr.generation if self.relogin_mgr is not None else 0
            cur_fn = getattr(self.client, fn_name, fn) if (relogged and fn_name and self.client is not None) else fn
            self.pause.wait()
            self.limiter.wait()
            try:
                resp = cur_fn(*args, **kwargs)
            except Exception as e:  # noqa: BLE001
                last_err = e
                msg = str(e)
                if LOGIN_PAT.search(msg):
                    if not relogged and self._try_relogin(seen_gen, f"{op_name}: {msg}"):
                        relogged = True
                        continue
                    raise self.fatal_cls(f"115 登录失效 ({op_name}): {e}") from e
                if RISK_PAT.search(msg):
                    self.pause.hit(self.risk_pause_seconds)
                if attempt + 1 >= self.retries:
                    raise BatchError(f"115 调用失败 ({op_name}): {type(e).__name__}: {e}") from e
                self.sleep(2 * (attempt + 1))
                continue

            if not isinstance(resp, dict):
                return {"state": True, "raw": resp}

            err_txt = str(resp.get("error") or resp.get("message") or resp.get("statusmsg") or "")
            errno = resp.get("errno") or resp.get("errNo") or resp.get("statuscode") or resp.get("code")
            if LOGIN_PAT.search(err_txt) or str(errno) in ("99", "990001"):
                if not relogged and self._try_relogin(seen_gen, f"{op_name}: errno={errno} {err_txt}"):
                    relogged = True
                    continue
                raise self.fatal_cls(f"115 登录失效 ({op_name}): errno={errno} {err_txt}".strip())

            is_risk = bool(RISK_PAT.search(err_txt) or str(errno) == "405")
            if is_risk:
                self.pause.hit(self.risk_pause_seconds)
                if attempt + 1 < self.retries:
                    continue
                raise BatchError(f"115 触发风控/限流 ({op_name}): errno={errno} {err_txt}".strip())

            if resp.get("state") is False:
                raise BatchError(f"115 接口返回失败 ({op_name}): errno={errno} {err_txt}".strip())

            return resp

        raise BatchError(f"115 调用失败 ({op_name}): {last_err}")

    # ---------------------------------------------------------------- 1. 建多级目录 / 查目录 ID

    def ensure_dir(self, path: str, pid: int | str = 0, *, app: str = "chrome") -> int:
        """通过 fs_makedirs_app 一次创建整条多级目录（已存在时幂等返回原 cid）。

        替代 fs_dir_getid：每个目录少 1 次调用，且避开网页端 405 拦截；
        结果缓存到 dir_cache[(pid, norm_path)]，同路径重复调用 0 API 开销。
        """
        base_pid = int(pid)
        norm = normalize_115_path(path)
        if not norm:
            return base_pid
        parts = norm.split("/")
        if len(parts) > MAX_MKDIR_DEPTH:
            raise ValueError(f"115 目录层级超过上限 {MAX_MKDIR_DEPTH} 级：{norm!r}")

        cache_key = (base_pid, norm)
        with self._dir_lock:
            cached = self.dir_cache.get(cache_key)
            if cached is not None:
                return cached

            if not hasattr(self.client, "fs_makedirs_app"):
                raise BatchError("当前 p115client 实例不支持 fs_makedirs_app，请确认版本为 p115client>=0.0.9.7.8.3")

            resp = self._call("fs_makedirs_app", self.client.fs_makedirs_app, norm, pid=base_pid, app=app)
            cid = extract_dir_cid(resp)
            if cid is None:
                raise BatchError(f"fs_makedirs_app 未返回有效 cid (path={norm!r}, pid={base_pid}): {resp}")
            self.dir_cache[cache_key] = cid
            self._known_cids.add(cid)
            return cid

    def ensure_dirs(
        self,
        paths: Iterable[str],
        pid: int | str = 0,
        *,
        app: str = "chrome",
        dry_run: bool = False,
    ) -> dict[str, int | None]:
        """串行、受限速地批量确保多条目录路径存在（严禁使用并发 tool.batch_mkdir）。"""
        base_pid = int(pid)
        ordered: list[str] = []
        seen: set[str] = set()
        for raw in paths:
            norm = normalize_115_path(raw)
            if norm and norm not in seen:
                seen.add(norm)
                ordered.append(norm)

        result: dict[str, int | None] = {}
        for norm in ordered:
            if dry_run:
                result[norm] = self.dir_cache.get((base_pid, norm))
            else:
                result[norm] = self.ensure_dir(norm, pid=base_pid, app=app)
        return result

    def verify_dir_exists(self, cid: int | str) -> int:
        """校验目标目录 cid 真实存在，防止 fs_move 产生悬空节点。"""
        target_cid = int(cid)
        if target_cid < 0:
            raise ValueError(f"非法目录 ID：{cid}")
        if target_cid in self._known_cids:
            return target_cid
        if not hasattr(self.client, "fs_files"):
            return target_cid
        resp = self._call("fs_files(verify_dst)", self.client.fs_files, {"cid": target_cid, "limit": 1})
        if resp.get("state") is False:
            raise BatchError(f"目标目录 cid={target_cid} 不存在或不可访问，拒绝移动以防产生悬空节点")
        self._known_cids.add(target_cid)
        return target_cid

    # ---------------------------------------------------------------- 2. 移动前查冲突 + 批量移动

    def check_move_conflicts(
        self,
        fids: Iterable[int | str],
        dst_cid: int | str,
        *,
        chunk_size: int = DEFAULT_CONFLICT_BATCH,
    ) -> dict[str, Any]:
        """调用 fs_move_check_conflict 检查目标目录是否存在同名冲突（替代列目录查重）。"""
        ids = dedupe_ids(fids)
        target_cid = int(dst_cid)
        if not ids:
            return {"has_conflict": False, "conflict_fids": set(), "conflict_items": [], "chunks": 0}
        if not hasattr(self.client, "fs_move_check_conflict"):
            raise BatchError("当前 p115client 实例不支持 fs_move_check_conflict")

        all_fids: set[str] = set()
        all_items: list[dict] = []
        has_any = False
        n_chunks = 0
        for part in chunked(ids, min(max(1, int(chunk_size)), MAX_MOVE_BATCH)):
            n_chunks += 1
            resp = self._call("fs_move_check_conflict", self.client.fs_move_check_conflict, part, pid=target_cid)
            has_c, c_fids, c_items = parse_conflict_response(resp)
            if has_c:
                has_any = True
            all_fids.update(c_fids)
            all_items.extend(c_items)

        return {
            "has_conflict": has_any,
            "conflict_fids": all_fids,
            "conflict_items": all_items,
            "chunks": n_chunks,
        }

    def batch_move(
        self,
        fids: Iterable[int | str],
        *,
        dst_cid: int | str | None = None,
        dst_path: str | None = None,
        base_pid: int | str = 0,
        check_conflict: bool = True,
        on_conflict: str = "skip",
        verify_dst: bool = True,
        chunk_size: int = DEFAULT_MOVE_BATCH,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        """批量移动文件/目录到同一个目标目录（单批最多 50,000 个，严格串行）。

        安全保护：
        1. 优先用 fs_makedirs_app 确保 dst_path 存在，或校验 dst_cid 存在，杜绝悬空节点；
        2. 默认先调用 fs_move_check_conflict 检查同名冲突，避免 115 默认覆盖同名文件；
        3. 全程持有 serial_lock，绝不与其它移动/删除操作并发执行。
        """
        if on_conflict not in VALID_CONFLICT_ACTIONS:
            raise ValueError(f"on_conflict 必须是 {VALID_CONFLICT_ACTIONS} 之一，收到: {on_conflict!r}")
        if dst_cid is None and not normalize_115_path(dst_path or ""):
            raise ValueError("batch_move 必须指定 dst_cid 或 dst_path")

        ids = dedupe_ids(fids)
        step = min(max(1, int(chunk_size)), MAX_MOVE_BATCH)
        norm_dst = normalize_115_path(dst_path or "")

        if dry_run:
            return {
                "dry_run": True,
                "dst_cid": int(dst_cid) if dst_cid is not None else self.dir_cache.get((int(base_pid), norm_dst)),
                "dst_path": norm_dst,
                "requested": len(ids),
                "moved": 0,
                "skipped_conflicts": [],
                "conflict_items": [],
                "chunks": (len(ids) + step - 1) // step if ids else 0,
            }

        if not ids:
            target_cid = self.ensure_dir(norm_dst, pid=base_pid) if norm_dst else int(dst_cid)  # type: ignore[arg-type]
            return {
                "dry_run": False,
                "dst_cid": target_cid,
                "dst_path": norm_dst,
                "requested": 0,
                "moved": 0,
                "skipped_conflicts": [],
                "conflict_items": [],
                "chunks": 0,
            }

        with self.serial_lock:
            if norm_dst:
                target_cid = self.ensure_dir(norm_dst, pid=base_pid)
            else:
                target_cid = int(dst_cid)  # type: ignore[arg-type]
                if verify_dst:
                    target_cid = self.verify_dir_exists(target_cid)

            moved_count = 0
            skipped_conflicts: list[str] = []
            conflict_items: list[dict] = []
            executed_chunks = 0

            for part in chunked(ids, step):
                to_move = list(part)
                policy_json: str | None = None

                if check_conflict:
                    chk = self.check_move_conflicts(part, target_cid)
                    if chk["has_conflict"]:
                        conflict_items.extend(chk["conflict_items"])
                        c_fids: set[str] = chk["conflict_fids"]
                        if on_conflict == "abort":
                            raise BatchConflictError(
                                f"移动目标 cid={target_cid} 存在同名冲突 ({len(c_fids) or len(chk['conflict_items'])} 项)，已中止",
                                conflict_fids=c_fids,
                                conflict_items=chk["conflict_items"],
                            )
                        if on_conflict == "skip":
                            if c_fids:
                                skipped_conflicts.extend([fid for fid in part if fid in c_fids])
                                to_move = [fid for fid in part if fid not in c_fids]
                            else:
                                # 115 返回了有冲突但未返回逐项 fid：宁可跳过整批也不盲目覆盖
                                skipped_conflicts.extend(part)
                                to_move = []
                        elif on_conflict in NATIVE_CONFLICT_POLICIES:
                            targets = sorted(c_fids) if c_fids else part
                            policy_json = json.dumps(
                                {fid: {"action": on_conflict} for fid in targets},
                                ensure_ascii=False,
                                separators=(",", ":"),
                            )

                if not to_move:
                    continue

                executed_chunks += 1
                if policy_json is not None:
                    payload: dict[str, Any] = {f"fid[{i}]": fid for i, fid in enumerate(to_move)}
                    payload["pid"] = target_cid
                    payload["conflict_policy"] = policy_json
                    self._call("fs_move", self.client.fs_move, payload)
                else:
                    self._call("fs_move", self.client.fs_move, to_move, pid=target_cid)
                moved_count += len(to_move)
                if self.cd2_sync is not None:
                    try:
                        self.cd2_sync.sync_move(to_move, target_cid)
                    except Exception as e:  # noqa: BLE001
                        if self.logger:
                            self.logger(f"[cd2-sync] 警告：回写 move 缓存失败（云端已移动成功）：{e}")

        return {
            "dry_run": False,
            "dst_cid": target_cid,
            "dst_path": norm_dst,
            "requested": len(ids),
            "moved": moved_count,
            "skipped_conflicts": skipped_conflicts,
            "conflict_items": conflict_items,
            "chunks": executed_chunks,
        }

    def batch_move_groups(
        self,
        groups: Mapping[str | int, Iterable[int | str]],
        *,
        base_pid: int | str = 0,
        check_conflict: bool = True,
        on_conflict: str = "skip",
        chunk_size: int = DEFAULT_MOVE_BATCH,
        dry_run: bool = False,
    ) -> list[dict[str, Any]]:
        """按目标目录分组串行批量移动（支持目标是目录路径 str 或目录 cid int）。"""
        results: list[dict[str, Any]] = []
        for dst, fids in groups.items():
            if isinstance(dst, int):
                res = self.batch_move(
                    fids,
                    dst_cid=dst,
                    check_conflict=check_conflict,
                    on_conflict=on_conflict,
                    chunk_size=chunk_size,
                    dry_run=dry_run,
                )
            else:
                res = self.batch_move(
                    fids,
                    dst_path=str(dst),
                    base_pid=base_pid,
                    check_conflict=check_conflict,
                    on_conflict=on_conflict,
                    chunk_size=chunk_size,
                    dry_run=dry_run,
                )
            results.append(res)
        return results

    # ---------------------------------------------------------------- 3. 跨目录全局攒批改名

    def batch_rename(
        self,
        pairs: Mapping[int | str, str] | Iterable[tuple[int | str, str]],
        *,
        chunk_size: int = DEFAULT_RENAME_BATCH,
        old_names: Mapping[int | str, str] | None = None,
        allow_ext_change: bool = False,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        """通过 fs_rename 跨目录全局攒批重命名（默认每批 1,000 个）。

        安全保护：
        - 校验新名称必须是纯文件名（不含斜杠）且非空；
        - 若提供 old_names 且原名带扩展名，则强制保留扩展名（防止 115 截断最后一个点号后的内容）；
        - 新旧名称一致的自动跳过，不浪费 API 次数。
        """
        raw_items = list(pairs.items()) if isinstance(pairs, Mapping) else list(pairs)
        old_map = {str(k).strip(): str(v) for k, v in (old_names or {}).items()}

        # 去重（同一 fid 多次出现取最后一次）并校验
        dedup_map: dict[str, str] = {}
        unchanged = 0
        for raw_fid, raw_name in raw_items:
            fid = str(raw_fid).strip()
            new_name = str(raw_name)
            if not fid:
                raise ValueError("批量改名存在空 fid")
            if not new_name or not new_name.strip():
                raise ValueError(f"批量改名新名称不能为空: fid={fid}")
            if "/" in new_name or "\\" in new_name:
                raise ValueError(f"批量改名只接受文件名（不能含路径斜杠）: fid={fid} new_name={new_name!r}")

            if fid in old_map:
                old_name = old_map[fid]
                if old_name == new_name:
                    unchanged += 1
                    continue
                old_ext = extract_file_ext(old_name)
                new_ext = extract_file_ext(new_name)
                if old_ext and not allow_ext_change:
                    if not new_ext:
                        raise ValueError(
                            f"115 批量改名必须带上扩展名，否则会截断最后一个点号后的内容："
                            f"fid={fid} {old_name!r} -> {new_name!r}"
                        )
                    if new_ext.lower() != old_ext.lower():
                        raise ValueError(
                            f"115 批量改名不支持变更扩展名 ({old_ext} -> {new_ext})："
                            f"fid={fid} {old_name!r} -> {new_name!r}"
                        )

            dedup_map[fid] = new_name

        clean_pairs = list(dedup_map.items())
        step = min(max(1, int(chunk_size)), MAX_RENAME_BATCH)
        if dry_run:
            return {
                "dry_run": True,
                "requested": len(clean_pairs),
                "renamed": 0,
                "unchanged": unchanged,
                "chunks": (len(clean_pairs) + step - 1) // step if clean_pairs else 0,
            }

        renamed = 0
        executed_chunks = 0
        total_chunks = (len(clean_pairs) + step - 1) // step if clean_pairs else 0
        t0 = time.monotonic()
        for part in chunked(clean_pairs, step):
            executed_chunks += 1
            t1 = time.monotonic()
            self._call("fs_rename", self.client.fs_rename, part)
            renamed += len(part)
            if self.cd2_sync is not None:
                try:
                    self.cd2_sync.sync_rename(part)
                except Exception as e:  # noqa: BLE001
                    if self.logger:
                        self.logger(f"[cd2-sync] 警告：回写 rename 缓存失败（云端已改名成功）：{e}")
            if self.logger and total_chunks > 1:
                self.logger(
                    f"[batch rename] chunk {executed_chunks}/{total_chunks} "
                    f"renamed={renamed}/{len(clean_pairs)} ({time.monotonic() - t1:.1f}s / total {time.monotonic() - t0:.1f}s)"
                )

        return {
            "dry_run": False,
            "requested": len(clean_pairs),
            "renamed": renamed,
            "unchanged": unchanged,
            "chunks": executed_chunks,
        }

    # ---------------------------------------------------------------- 4. 串行批量删除

    def batch_delete(
        self,
        fids: Iterable[int | str],
        *,
        chunk_size: int = DEFAULT_DELETE_BATCH,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        """通过 fs_delete 批量删除文件/目录（严格串行，与移动/回收站互斥）。"""
        ids = dedupe_ids(fids)
        step = max(1, int(chunk_size))
        if dry_run:
            return {
                "dry_run": True,
                "requested": len(ids),
                "deleted": 0,
                "chunks": (len(ids) + step - 1) // step if ids else 0,
            }
        if not ids:
            return {"dry_run": False, "requested": 0, "deleted": 0, "chunks": 0}

        deleted = 0
        executed_chunks = 0
        total_chunks = (len(ids) + step - 1) // step
        t0 = time.monotonic()
        with self.serial_lock:
            for part in chunked(ids, step):
                executed_chunks += 1
                t1 = time.monotonic()
                self._call("fs_delete", self.client.fs_delete, part)
                deleted += len(part)
                if self.cd2_sync is not None:
                    try:
                        self.cd2_sync.sync_delete(part)
                    except Exception as e:  # noqa: BLE001
                        if self.logger:
                            self.logger(f"[cd2-sync] 警告：回写 delete 缓存失败（云端已删除成功）：{e}")
                if self.logger and total_chunks > 1:
                    self.logger(
                        f"[batch delete] chunk {executed_chunks}/{total_chunks} "
                        f"deleted={deleted}/{len(ids)} ({time.monotonic() - t1:.1f}s / total {time.monotonic() - t0:.1f}s)"
                    )

        return {
            "dry_run": False,
            "requested": len(ids),
            "deleted": deleted,
            "chunks": executed_chunks,
        }

    # ---------------------------------------------------------------- 5. 批量计划执行（供洗版/整理脚本直接复用）

    def execute_plan(self, plan: Mapping[str, Any], *, dry_run: bool = True) -> dict[str, Any]:
        """按安全顺序执行结构化批量计划：mkdirs -> renames -> moves -> deletes。

        plan JSON 结构示例：
        {
          "base_pid": 0,
          "mkdirs": ["电影/2026", "剧集/新番"],
          "renames": [{"fid": "123", "old_name": "a.mkv", "new_name": "b.mkv"}],
          "moves": [{"dst_path": "待删除/洗版", "fids": ["456", "789"], "on_conflict": "skip"}],
          "deletes": ["111", "222"]
        }
        """
        base_pid = int(plan.get("base_pid") or 0)
        summary: dict[str, Any] = {"dry_run": dry_run, "mkdirs": {}, "renames": None, "moves": [], "deletes": None}

        mkdirs = plan.get("mkdirs") or []
        if mkdirs:
            summary["mkdirs"] = self.ensure_dirs(mkdirs, pid=base_pid, dry_run=dry_run)

        renames = plan.get("renames") or []
        if renames:
            pairs, old_names = parse_rename_entries(renames)
            summary["renames"] = self.batch_rename(pairs, old_names=old_names, dry_run=dry_run)

        moves = plan.get("moves") or []
        for mv in moves:
            if not isinstance(mv, Mapping):
                raise ValueError(f"moves 条目必须是对象：{mv!r}")
            summary["moves"].append(
                self.batch_move(
                    mv.get("fids") or [],
                    dst_cid=mv.get("dst_cid"),
                    dst_path=mv.get("dst_path"),
                    base_pid=int(mv.get("base_pid", base_pid)),
                    check_conflict=bool(mv.get("check_conflict", True)),
                    on_conflict=str(mv.get("on_conflict") or "skip"),
                    chunk_size=int(mv.get("chunk_size") or DEFAULT_MOVE_BATCH),
                    dry_run=dry_run,
                )
            )

        deletes = plan.get("deletes") or []
        if deletes:
            summary["deletes"] = self.batch_delete(deletes, dry_run=dry_run)

        return summary


def load_ids_from_file(path: Path) -> list[str]:
    """从文本文件（每行一个 ID，忽略 # 注释）或 JSON 数组/对象中读取 ID 列表。"""
    text = path.read_text(encoding="utf-8").strip()
    if not text:
        return []
    if text[0] in ("[", "{"):
        raw = json.loads(text)
        if isinstance(raw, list):
            return dedupe_ids(raw)
        if isinstance(raw, dict):
            for k in ("fids", "ids", "deletes", "cids"):
                if isinstance(raw.get(k), list):
                    return dedupe_ids(raw[k])
        raise ValueError(f"无法从 JSON 文件提取 ID 列表：{path}")
    ids: list[str] = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        ids.append(line.split()[0])
    return dedupe_ids(ids)


def parse_rename_entries(raw: Any) -> tuple[list[tuple[str, str]], dict[str, str]]:
    """解析改名映射：支持 {fid: new_name}、[[fid, new_name], ...]、[{"fid": ..., "new_name": ..., "old_name": ...}]。"""
    pairs: list[tuple[str, str]] = []
    old_names: dict[str, str] = {}
    if isinstance(raw, Mapping):
        for fid, new_name in raw.items():
            pairs.append((str(fid).strip(), str(new_name)))
        return pairs, old_names
    if isinstance(raw, list):
        for item in raw:
            if isinstance(item, Mapping):
                fid = str(item.get("fid") or item.get("id") or "").strip()
                new_name = str(item.get("new_name") or item.get("name") or "")
                pairs.append((fid, new_name))
                if item.get("old_name") is not None:
                    old_names[fid] = str(item["old_name"])
            elif isinstance(item, (list, tuple)) and len(item) >= 2:
                fid = str(item[0]).strip()
                pairs.append((fid, str(item[1])))
                if len(item) >= 3 and item[2] is not None:
                    old_names[fid] = str(item[2])
            else:
                raise ValueError(f"无法解析改名条目：{item!r}")
        return pairs, old_names
    raise ValueError(f"改名映射格式不支持：{type(raw).__name__}")
