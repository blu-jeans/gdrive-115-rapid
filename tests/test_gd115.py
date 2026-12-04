"""gd115.py 单元测试：只 mock 115 客户端与 Google 读取，测试真实实现。

运行：python -m unittest discover -s tests -v
"""
import argparse
import json
import sys
import tempfile
import unittest
from hashlib import sha1
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import gd115  # noqa: E402


class FakeClient:
    def __init__(self, responses=None, sample_responses=None):
        self.responses = list(responses or [])
        self.sample_responses = list(sample_responses or [])
        self.payloads = []
        self.sample_calls = []

    def upload_init(self, payload):
        self.payloads.append(payload)
        r = self.responses.pop(0)
        if isinstance(r, Exception):
            raise r
        return r

    def upload_file_sample(self, file, pid=0, filename="", dirname=""):
        self.sample_calls.append({"data": file, "pid": pid, "filename": filename, "dirname": dirname})
        r = self.sample_responses.pop(0)
        if isinstance(r, Exception):
            raise r
        return r


class FakeReader:
    def __init__(self, data: bytes):
        self.data = data
        self.calls = []
        self.all_calls = []

    def read(self, path, rng):
        self.calls.append((path, rng))
        a, b = map(int, rng.split("-"))
        return self.data[a:b + 1]

    def read_all(self, path, max_bytes=0):
        self.all_calls.append((path, max_bytes))
        if max_bytes > 0 and len(self.data) > max_bytes:
            raise IOError("too large")
        return self.data


def fast_limiter():
    return gd115.RateLimiter(1000)


class ParseSrcTest(unittest.TestCase):
    def test_folder_url(self):
        self.assertEqual(gd115.parse_src("https://drive.google.com/drive/u/1/folders/1aBcDeFgHiJkLmNoPqRsTuVwXyZ012345"),
                         ("1aBcDeFgHiJkLmNoPqRsTuVwXyZ012345", ""))
        self.assertEqual(gd115.parse_src("https://drive.google.com/drive/folders/0AbCdEfGhIjKlMnOpQR?usp=sharing"),
                         ("0AbCdEfGhIjKlMnOpQR", ""))

    def test_bare_id_and_prefixes(self):
        self.assertEqual(gd115.parse_src("1ZyXwVuTsRqPoNmLkJiHgFeDcBa987654"), ("1ZyXwVuTsRqPoNmLkJiHgFeDcBa987654", ""))
        self.assertEqual(gd115.parse_src("id:abc"), ("abc", ""))
        self.assertEqual(gd115.parse_src("path:Series_Old_CHN_2024_Archive_ABC"), (None, "Series_Old_CHN_2024_Archive_ABC"))

    def test_paths(self):
        self.assertEqual(gd115.parse_src("/Series_Old_CHN/"), (None, "Series_Old_CHN"))
        self.assertEqual(gd115.parse_src("Movies/2024"), (None, "Movies/2024"))
        self.assertEqual(gd115.parse_src(""), (None, ""))
        self.assertEqual(gd115.src_key(""), "root")
        self.assertEqual(gd115.src_key("Movies/2024"), "Movies_2024")

    def test_rclone_args(self):
        ns = argparse.Namespace(src="1ZyXwVuTsRqPoNmLkJiHgFeDcBa987654", remote="gd", drive_id="0ACP")
        self.assertEqual(gd115.rclone_src_args(ns),
                         ("gd:", ["--drive-root-folder-id", "1ZyXwVuTsRqPoNmLkJiHgFeDcBa987654",
                                  "--drive-team-drive", "0ACP"]))
        ns = argparse.Namespace(src="Movies", remote="g2", drive_id="")
        self.assertEqual(gd115.rclone_src_args(ns), ("g2:Movies", []))


class RateLimiterTest(unittest.TestCase):
    def test_spacing(self):
        now = [0.0]
        slept = []

        def sleep(d):
            slept.append(d)
            now[0] += d

        rl = gd115.RateLimiter(3, clock=lambda: now[0], sleep=sleep)
        stamps = []
        for _ in range(7):
            rl.wait()
            stamps.append(now[0])
        # 任意 1 秒窗口内不超过 3 次
        for i in range(len(stamps) - 3):
            self.assertGreaterEqual(stamps[i + 3] - stamps[i], 1.0 - 1e-9)


class RapidOneTest(unittest.TestCase):
    def setUp(self):
        self.data = bytes(range(256)) * 8192  # 2 MiB
        self.h = sha1(self.data).hexdigest()

    def run_one(self, client, reader=None, dst_path="dst/x", path="Show/S01/e01.mkv"):
        reader = reader or FakeReader(self.data)
        res = gd115.rapid_one(client, fast_limiter(), gd115.Pause(), reader,
                              path, len(self.data), self.h, 123, dst_path)
        return res, reader

    def test_direct_ok(self):
        c = FakeClient([{"status": 2, "pickcode": "pc1"}])
        (st, _msg, pc, _info), reader = self.run_one(c)
        self.assertEqual((st, pc), ("ok", "pc1"))
        p = c.payloads[0]
        self.assertEqual(p["filename"], "e01.mkv")
        self.assertEqual(p["fileid"], self.h.upper())
        self.assertEqual(p["target"], "U_1_123")
        self.assertEqual(p["path"], "dst/x/Show/S01")
        self.assertEqual(reader.calls, [])

    def test_sign_check_then_ok(self):
        c = FakeClient([{"status": 7, "sign_key": "k1", "sign_check": "1000-1999"},
                        {"status": 2, "pickcode": "pc2"}])
        (st, _msg, pc, _info), reader = self.run_one(c)
        self.assertEqual((st, pc), ("ok", "pc2"))
        self.assertEqual(reader.calls, [("Show/S01/e01.mkv", "1000-1999")])
        second = c.payloads[1]
        self.assertEqual(second["sign_key"], "k1")
        self.assertEqual(second["sign_val"], sha1(self.data[1000:2000]).hexdigest().upper())
        self.assertNotIn("sign_key", c.payloads[0])

    def test_not_instant_never_uploads(self):
        c = FakeClient([{"status": 1, "bucket": "x", "object": "y"}])
        (st, msg, pc, _info), _ = self.run_one(c)
        self.assertEqual(st, "not_instant")
        self.assertIsNone(pc)
        self.assertEqual(len(c.payloads), 1)

    def test_root_file_and_empty_dst(self):
        c = FakeClient([{"status": 2}])
        self.run_one(c, dst_path="", path="poster.jpg")
        self.assertEqual(c.payloads[0]["path"], "")
        self.assertEqual(c.payloads[0]["filename"], "poster.jpg")

    def test_risk_pauses(self):
        c = FakeClient([{"status": 0, "statuscode": 0, "statusmsg": "操作过于频繁，请稍后再试"}])
        pause = gd115.Pause()
        st, msg, _, _ = gd115.rapid_one(c, fast_limiter(), pause, FakeReader(self.data),
                                     "a.mkv", 10, self.h, 0, "")
        self.assertEqual(st, "error")
        self.assertTrue(msg.startswith("risk:"))
        self.assertGreater(pause.until, 0)

    def test_login_invalid_is_fatal(self):
        c = FakeClient([{"status": 0, "statusmsg": "请重新登录"}])
        with self.assertRaises(gd115.FatalError):
            self.run_one(c)

    def test_other_error(self):
        c = FakeClient([{"status": 0, "statuscode": 413, "statusmsg": "网络异常"}])
        (st, msg, _, _), _ = self.run_one(c)
        self.assertEqual(st, "error")
        self.assertIn("413", msg)

    def test_transient_exception_retried(self):
        gd115.time.sleep, orig = (lambda _s: None), gd115.time.sleep
        try:
            c = FakeClient([RuntimeError("401"), {"status": 2}])
            (st, _, _, _), _ = self.run_one(c)
        finally:
            gd115.time.sleep = orig
        self.assertEqual(st, "ok")
        self.assertEqual(len(c.payloads), 2)


class SnapshotTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.args = argparse.Namespace(src="1ZyXwVuTsRqPoNmLkJiHgFeDcBa987654", db="", state_dir=self.tmp.name)
        self.con = gd115.open_db(self.args)

    def tearDown(self):
        self.con.close()
        self.tmp.cleanup()

    @staticmethod
    def item(path, size, h):
        return {"Path": path, "Size": size, "Hashes": {"sha1": h} if h else {}, "ID": path, "ModTime": "t"}

    def test_scan_merge_and_select(self):
        s = gd115.apply_scan(self.con, [self.item("a", 1, "AA"), self.item("b", 2, None),
                                        self.item("c", 3, "cc"), {"Path": "d", "IsDir": True, "Size": -1}],
                             "src", 100)
        self.assertEqual((s["files"], s["new"], s["no_sha1"]), (3, 3, 1))
        self.assertEqual(self.con.execute("SELECT sha1 FROM files WHERE path='a'").fetchone()[0], "aa")
        self.assertEqual([r[0] for r in gd115.select_todo(self.con, False, False, 0)], ["a", "c"])

        self.con.execute("UPDATE files SET status='ok' WHERE path='a'")
        self.con.execute("UPDATE files SET status='error' WHERE path='c'")
        self.assertEqual(gd115.select_todo(self.con, False, False, 0), [])
        self.assertEqual([r[0] for r in gd115.select_todo(self.con, True, False, 0)], ["c"])

        # 第二次 scan：a 内容变化 -> 重置；c 已从源删除 -> 不再处理；新增 e
        s = gd115.apply_scan(self.con, [self.item("a", 5, "a2"), self.item("b", 2, None), self.item("e", 1, "ee")],
                             "src", 200)
        self.assertEqual((s["changed"], s["new"], s["missing"]), (1, 1, 1))
        self.assertEqual([r[0] for r in gd115.select_todo(self.con, True, False, 0)], ["a", "e"])
        self.assertEqual([r[0] for r in gd115.select_todo(self.con, True, False, 1)], ["a"])


class RapidInfoTest(unittest.TestCase):
    def setUp(self):
        self.data = bytes(range(256)) * 64
        self.h = sha1(self.data).hexdigest()
        self.tmp = tempfile.TemporaryDirectory()
        self.con = gd115.open_db(argparse.Namespace(src="path:x", db="", state_dir=self.tmp.name))

    def tearDown(self):
        self.con.close()
        self.tmp.cleanup()

    def test_info_has_full_params_after_sign_check(self):
        c = FakeClient([{"status": 7, "statuscode": 701, "statusmsg": "sig invalid", "sign_key": "k1",
                         "sign_check": "10-19"},
                        {"status": 2, "statuscode": 0, "pickcode": "pc9", "bucket": "b", "callback": {"x": 1}}])
        st, _msg, pc, info = gd115.rapid_one(c, fast_limiter(), gd115.Pause(), FakeReader(self.data),
                                             "A/b.mkv", len(self.data), self.h, 77, "root")
        self.assertEqual((st, pc), ("ok", "pc9"))
        self.assertEqual(info["upload_init"], c.payloads[1])  # 记录的就是最终提交的完整参数
        self.assertEqual(info["upload_init"]["sign_val"], sha1(self.data[10:20]).hexdigest().upper())
        self.assertEqual(info["sign_check"], "10-19")
        self.assertEqual(info["first"]["statuscode"], 701)
        self.assertEqual(info["resp"], {"status": 2, "statuscode": 0, "pickcode": "pc9"})  # 回调等不记录

    def test_rapid_log_writes_db_and_jsonl_per_file(self):
        log = gd115.RapidLog(self.con)
        info = {"upload_init": gd115.build_payload("A/b.mkv", 5, "ab", 1, "d"), "resp": {"status": 2}}
        log.write("A/b.mkv", "ok", "t=0.1", "pc", info)
        # 未 close 也已落盘
        lines = log.jsonl_path.read_text(encoding="utf-8").splitlines()
        log.write("A/c.mkv", "not_instant", "x", None, None)
        log.close()
        rec = json.loads(lines[0])
        self.assertEqual(rec["upload_init"], {"filename": "b.mkv", "fileid": "AB", "filesize": 5,
                                              "target": "U_1_1", "path": "d/A"})
        self.assertEqual((rec["status"], rec["pickcode"], rec["api"]), ("ok", "pc", gd115.UPLOAD_INIT_API))
        rows = self.con.execute("SELECT path,status,info FROM rapid_log ORDER BY id").fetchall()
        self.assertEqual([r[:2] for r in rows], [("A/b.mkv", "ok"), ("A/c.mkv", "not_instant")])
        self.assertEqual(json.loads(rows[0][2]), rec)
        self.assertEqual(len(log.jsonl_path.read_text(encoding="utf-8").splitlines()), 2)


class SkipTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.con = gd115.open_db(argparse.Namespace(src="path:x", db="", state_dir=self.tmp.name))

    def tearDown(self):
        self.con.close()
        self.tmp.cleanup()

    def test_parse_size(self):
        self.assertEqual(gd115.parse_size("1M"), 1024 ** 2)
        self.assertEqual(gd115.parse_size("0"), 0)
        self.assertEqual(gd115.parse_size("1.5GiB"), int(1.5 * 1024 ** 3))
        with self.assertRaises(ValueError):
            gd115.parse_size("abc")

    def test_skip_and_restore(self):
        big = 50 * 1024 ** 2
        items = [SnapshotTest.item(p, s, "aa") for p, s in
                 [("M/movie.mkv", big), ("M/movie.chs.srt", 40_000), ("M/movie.ass", big), ("M/poster.jpg", 90_000),
                  ("M/movie.nfo", 2_000), ("M/sample.mkv", 1_957), ("M/README", big)]]
        gd115.apply_scan(self.con, items, "src", 1)
        self.con.execute("UPDATE files SET status='ok' WHERE path='M/README'")
        exts = set(gd115.DEFAULT_SKIP_EXT.split(","))
        self.assertEqual(gd115.apply_skips(self.con, exts, 1024 ** 2), 5)
        self.assertEqual([r[0] for r in gd115.select_todo(self.con, True, True, 0)], ["M/movie.mkv"])
        msg = self.con.execute("SELECT status,msg FROM files WHERE path='M/movie.ass'").fetchone()
        self.assertEqual(msg, ("skipped", "跳过：.ass"))
        # 放宽规则后恢复为待处理；已完成的不受影响
        self.assertEqual(gd115.apply_skips(self.con, {"nfo"}, 0), 1)
        self.assertEqual([r[0] for r in gd115.select_todo(self.con, False, False, 0)],
                         ["M/movie.ass", "M/movie.chs.srt", "M/movie.mkv", "M/poster.jpg", "M/sample.mkv"])
        self.assertEqual(self.con.execute("SELECT status FROM files WHERE path='M/README'").fetchone()[0], "ok")


HTML_TMPL = """<html><body><div id="toast"></div>
<script>
const META = {"rootIdx":0};
const NODES = %s;
function actButtonsHtml(relPath, sha1, stopProp) {
  const sp = stopProp ? 'event.stopPropagation();' : '';
  const pBtn = 'P'; const sBtn = 'S';
  return pBtn + sBtn;
}
</script></body></html>"""


class HtmlTest(unittest.TestCase):
    NODES = [[-1, "Root", 0, 0, 0, 0, [1, 2], []],
             [0, "Mv", 0, 0, 0, 0, [], [["a.mkv", 10, 0, "aa11"], ["dup.mkv", 7, 0, "dd"], ["n.srt", 3, 0, ""]]],
             [0, "Tv", 0, 0, 0, 0, [], [["b.mkv", 20, 0, "bb22"], ["dup.mkv", 7, 0, "DD"]]]]

    @staticmethod
    def rec(path, name, sha, size, status="ok", sign=False, target="U_1_9", ts="2026-11-30T00:00:00"):
        ui = {"filename": name, "fileid": sha.upper(), "filesize": size, "target": target, "path": path}
        r = {"ts": ts, "status": status, "pickcode": "pc" if status == "ok" else None, "upload_init": ui,
             "resp": {"status": 2 if status == "ok" else 1, "statuscode": 0}}
        if sign:
            ui.update(sign_key="k", sign_val="V")
            r["sign_check"] = "0-9"
        return r

    def test_build_map(self):
        recs = [self.rec("Root/Mv", "a.mkv", "aa11", 10, sign=True),
                self.rec("Other/X", "b.mkv", "bb22", 20, status="not_instant", target="U_1_5"),  # 只能按 SHA1 对应
                self.rec("Root/Tv", "dup.mkv", "dd", 7, status="not_instant"),
                self.rec("Zzz", "q.mkv", "ff", 1)]
        R, T, st = gd115.build_rapid_map(self.NODES, recs)
        self.assertEqual((st["by_path"], st["by_sha1"], st["unmatched"]), (2, 1, 1))
        self.assertEqual(R["1:0"], ["ok", "pc", "2026-11-30T00:00:00", 0, None, "0-9", "k", "V", 0])
        self.assertEqual(R["2:0"][0:5], ["not_instant", None, "2026-11-30T00:00:00", 1, "Other/X"])
        self.assertEqual(T, ["U_1_9", "U_1_5"])
        self.assertEqual(R["2:1"][0], "not_instant")
        self.assertNotIn("1:1", R)  # 同 SHA1 但路径不同，按路径记录不外溢
        self.assertNotIn("1:2", R)

    def test_exact_path_beats_sha1_match(self):
        recs = [self.rec("Root/Mv", "dup.mkv", "dd", 7, status="not_instant"),
                self.rec("Elsewhere", "dup.mkv", "dd", 7, status="ok")]
        R, _, _ = gd115.build_rapid_map(self.NODES, recs)
        self.assertEqual(R["1:1"][0], "not_instant")
        self.assertEqual(R["2:1"][0], "ok")

    def test_cmd_html_end_to_end(self):
        with tempfile.TemporaryDirectory() as d:
            src = Path(d, "list.html")
            src.write_text(HTML_TMPL % json.dumps(self.NODES), encoding="utf-8")
            con = gd115.open_db(argparse.Namespace(src="path:x", db=str(Path(d, "s.db")), state_dir=d))
            log = gd115.RapidLog(con)
            r = self.rec("Root/Mv", "a.mkv", "aa11", 10, sign=True)
            log.write("Mv/a.mkv", "ok", "", "pc", {k: r[k] for k in ("upload_init", "resp", "sign_check")})
            log.close()
            con.close()
            self.assertEqual(gd115.main(["html", "--in", str(src), "--state-dir", d, "--dst-cid", "9"]), 0)
            out = Path(d, "list.rapid.html").read_text(encoding="utf-8")
            self.assertIn("return pBtn + sBtn + rapidBtnHtml(relPath, sha1, sp);", out)
            self.assertLess(out.index("const RAPID = "), out.index("const META = "))
            data, _ = gd115.html_grab(out, "RAPID")
            self.assertEqual(data["R"]["1:0"][:2], ["ok", "pc"])
            self.assertEqual((data["dstCid"], data["api"]), (9, gd115.UPLOAD_INIT_API))
            nodes, _ = gd115.html_grab(out, "NODES")
            self.assertEqual(nodes, self.NODES)  # 原数据不变

    def test_unexpected_html_rejected(self):
        with self.assertRaises(ValueError):
            gd115.render_rapid_html("<script>\nconst NODES = [];\n</script>", {}, [], None)


class UploadSmallTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.con = gd115.open_db(argparse.Namespace(src="path:x", db="", state_dir=self.tmp.name))

    def tearDown(self):
        self.con.close()
        self.tmp.cleanup()

    def test_upload_small_direct_success(self):
        data = b"<movie><title>Test</title></movie>"
        c = FakeClient(sample_responses=[{"state": True, "data": {"pickcode": "pc_nfo"}}])
        r = FakeReader(data)
        st, msg, pc, info = gd115.upload_small_one(
            c, fast_limiter(), gd115.Pause(), r, "Movie/movie.nfo", len(data), None, 7, "dst", max_bytes=1024 * 1024
        )
        self.assertEqual((st, pc), ("uploaded", "pc_nfo"))
        self.assertIn("direct_upload", msg)
        self.assertEqual(info["mode"], "direct_upload")
        self.assertEqual(info["api"], gd115.UPLOAD_SAMPLE_API)
        self.assertEqual(c.payloads, [])  # 不走 initupload 秒传接口
        self.assertEqual(c.sample_calls, [{"data": data, "pid": 7, "filename": "movie.nfo", "dirname": "dst/Movie"}])

    def test_upload_small_size_limit_guard(self):
        c = FakeClient(sample_responses=[])
        st, msg, pc, _ = gd115.upload_small_one(
            c, fast_limiter(), gd115.Pause(), FakeReader(b"x" * 100), "M/a.srt", 100, None, 0, "", max_bytes=50
        )
        self.assertEqual(st, "error")
        self.assertIsNone(pc)
        self.assertIn("上限", msg)
        self.assertEqual(c.sample_calls, [])

    def test_apply_skips_recovers_skipped_and_no_hash_when_upload_small_enabled(self):
        big = 50 * 1024 ** 2
        items = [
            SnapshotTest.item("M/movie.mkv", big, "aa"),
            SnapshotTest.item("M/movie.nfo", 2_000, "bb"),
            SnapshotTest.item("M/poster.jpg", 80_000, None),  # 无 SHA1 的小海报
            SnapshotTest.item("M/huge.ass", 30 * 1024 ** 2, "cc"),  # 超过 20M 直传上限
        ]
        gd115.apply_scan(self.con, items, "src", 1)
        exts = set(gd115.DEFAULT_SKIP_EXT.split(","))
        # 默认关闭直传：nfo 和 huge.ass 被标为 skipped，poster 保持 no_hash
        self.assertEqual(gd115.apply_skips(self.con, exts, 1024 ** 2, upload_small=False), 2)
        # 开启直传（上限 20M）：nfo 与无 SHA1 的 poster 恢复为待处理，超过上限的 huge.ass 仍为 skipped
        self.assertEqual(gd115.apply_skips(self.con, exts, 1024 ** 2, upload_small=True, upload_small_max=20 * 1024 ** 2), 1)
        todo = [r[0] for r in gd115.select_todo(self.con, False, False, 0, allow_no_hash=True)]
        self.assertEqual(todo, ["M/movie.mkv", "M/movie.nfo", "M/poster.jpg"])


class SpaceCleanerTest(unittest.TestCase):
    class FakeSpaceClient:
        def __init__(self, remain_seq, dirs, rb_items, rb_pass=0, good_pwd=None):
            self.remain_seq = list(remain_seq)
            self.dirs = dirs
            self.rb_items = list(rb_items)
            self.rb_pass = rb_pass
            self.good_pwd = good_pwd
            self.deleted_cids = []
            self.clean_payloads = []

        def fs_index_info(self):
            rem = self.remain_seq[0] if len(self.remain_seq) == 1 else self.remain_seq.pop(0)
            return {"data": {"space_info": {"all_remain": {"size": rem}, "all_total": {"size": 30 * 1024 ** 4}}}}

        def fs_files(self, payload):
            return {"data": self.dirs}

        def fs_delete(self, cids):
            self.deleted_cids.extend(cids)
            return {"state": True}

        def recyclebin_list(self, payload):
            return {"count": len(self.rb_items), "rb_pass": self.rb_pass, "data": list(self.rb_items)}

        def recyclebin_clean(self, payload=None):
            self.clean_payloads.append(payload)
            pwd = (payload or {}).get("password")
            if self.rb_pass and self.good_pwd is not None and pwd != self.good_pwd:
                return {"state": False, "error": "安全密钥错误"}
            tids = set(str((payload or {}).get("tid", "")).split(","))
            self.rb_items = [x for x in self.rb_items if str(x.get("id")) not in tids]
            return {"state": True}

    def test_selective_tid_clean_and_rate_limiter_enforced(self):
        tib = 1024 ** 4
        now_ts = 1_700_000_000
        rb_items = [
            {"id": "tid_test", "file_name": "test_dir", "cid": 0, "dtime": now_ts},
            {"id": "tid_old_same_name", "file_name": "test_dir", "cid": 0, "dtime": now_ts - 3600},
            {"id": "tid_user_file", "file_name": "my_important_doc", "cid": 0, "dtime": now_ts},
        ]
        cli = self.FakeSpaceClient(
            remain_seq=[1 * tib, 25 * tib],
            dirs=[
                {"cid": 101, "n": "test_dir"},
                {"cid": 102, "n": "personal_keep"},
                {"cid": 103, "fid": 999, "n": "test_dir"},  # 同名文件不删
            ],
            rb_items=rb_items,
            rb_pass=1,
            good_pwd="secret",
        )
        wait_calls = []

        class CountingLimiter(gd115.RateLimiter):
            def wait(self):
                wait_calls.append(1)

        cleaner = gd115.SpaceCleaner(
            lambda: cli, CountingLimiter(1000), gd115.Pause(), 0,
            {"test_dir"}, 2 * tib, "secret", sleep=lambda _: None, clock=lambda: now_ts,
        )
        rem = cleaner.ensure_space("low space")
        self.assertEqual(cli.deleted_cids, [101])
        # 仅精准永久删除本次删掉的 tid_test，绝不触碰用户原有回收站文件与历史同名项
        self.assertEqual(cli.clean_payloads, [{"tid": "tid_test", "password": "secret"}])
        self.assertEqual([x["id"] for x in cli.rb_items], ["tid_old_same_name", "tid_user_file"])
        self.assertEqual(rem, 25 * tib)
        # 所有 115 调用（fs_index_info / fs_files / fs_delete / recyclebin_list / recyclebin_clean）均过限速器
        self.assertGreaterEqual(len(wait_calls), 6)

    def test_wrong_password_stops_immediately_without_looping(self):
        tib = 1024 ** 4
        now_ts = 1_700_000_000
        cli = self.FakeSpaceClient(
            remain_seq=[1 * tib],
            dirs=[{"cid": 101, "n": "test_dir"}],
            rb_items=[{"id": "tid_1", "file_name": "test_dir", "cid": 0, "dtime": now_ts}],
            rb_pass=1,
            good_pwd="right_pwd",
        )
        cleaner = gd115.SpaceCleaner(
            lambda: cli, fast_limiter(), gd115.Pause(), 0,
            {"test_dir"}, 2 * tib, "wrong_pwd", sleep=lambda _: None, clock=lambda: now_ts,
        )
        with self.assertRaises(gd115.FatalError):
            cleaner.clean("low")
        self.assertEqual(len(cli.clean_payloads), 1)  # 密码错误只试 1 次即停

    def test_empty_whitelist_rejected(self):
        cleaner = gd115.SpaceCleaner(lambda: None, fast_limiter(), gd115.Pause(), 0, set(), 2 * 1024 ** 4, sleep=lambda _: None)
        with self.assertRaises(gd115.FatalError):
            cleaner.clean("test")

    def test_skip_existing_sha1_file(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d, "exist.json")
            p.write_text(json.dumps({"matched_shas": ["aaaa"]}), encoding="utf-8")
            shas = gd115.load_sha1_set(p)
            self.assertEqual(shas, {"AAAA"})
            con = gd115.open_db(argparse.Namespace(src="path:x", db="", state_dir=d))
            try:
                gd115.apply_scan(con, [SnapshotTest.item("a.mkv", 10, "aaaa"), SnapshotTest.item("b.mkv", 20, "bbbb")], "s", 1)
                self.assertEqual(gd115.apply_existing_sha1_skips(con, shas), 1)
                self.assertEqual([r[0] for r in gd115.select_todo(con, False, False, 0)], ["b.mkv"])
            finally:
                con.close()


class HtmlTagsAndStatsTest(unittest.TestCase):
    RICH_HTML = """<html><head><style>.card-meta { white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.card-bar { height: 4px; }</style></head><body><script>
const META = {"rootIdx":0,"has115Cmp":true,"totalFiles":3,"in115Files":1,"onlyGdFiles":2,"in115Bytes":10,"in115SizeStr":"10 B","specs":{"in_115":1,"only_gd":2},"cards":[{"idx":0,"meta":"GD+115 1 (33.3%) · 仅GD 2 · 115已备 10 B"},{"idx":1,"meta":"2 文件 · 115已备 50.0% (10 B)"}],"sources":[{"idx":1,"in115Files":1,"onlyGdFiles":1,"in115Bytes":10,"in115SizeStr":"10 B"}]};
const NODES = [[-1,"Root",40,3,2,0,[1,2],[],1],[0,"Mv",30,2,0,0,[],[["a.mkv",10,0,"aa11",1],["b.mkv",20,0,"bb22"]],1],[0,"Tv",10,1,0,0,[],[["c.mkv",10,0,"cc33"]],0]];
const lbl1 = '<span class="b b-in115">GD+115</span>';
const lbl2 = '<span class="b b-in115">GD+115 全备</span>';
const defs = [['in115', 'GD+115 双盘', 1], ['onlygd', '仅 GD 独有', 2]];
function actButtonsHtml(relPath, sha1, stopProp) {
  const sp = stopProp ? 'event.stopPropagation();' : '';
  const pBtn = 'P'; const sBtn = 'S';
  return pBtn + sBtn;
}
</script></body></html>"""

    def test_update_tags_and_stats(self):
        with tempfile.TemporaryDirectory() as d:
            src = Path(d, "v14.html")
            src.write_text(self.RICH_HTML, encoding="utf-8")
            con = gd115.open_db(argparse.Namespace(src="path:x", db=str(Path(d, "s.db")), state_dir=d))
            gd115.apply_scan(con, [SnapshotTest.item("Mv/b.mkv", 20, "bb22")], "s", 1)
            con.execute("UPDATE files SET status='ok' WHERE path='Mv/b.mkv'")
            con.close()
            extra = Path(d, "cd2.txt")
            extra.write_text("aa11\n", encoding="utf-8")

            rc = gd115.main(["html", "--in", str(src), "--out", str(Path(d, "v15.html")),
                             "--state-dir", d, "--update-tags", "--extra-115-sha1", str(extra), "--no-rapid-btn"])
            self.assertEqual(rc, 0)
            out = Path(d, "v15.html").read_text(encoding="utf-8")
            self.assertIn(">115<", out)
            self.assertIn(">115 全可秒<", out)
            self.assertNotIn("GD+115", out)
            self.assertIn("'115 可秒'", out)
            self.assertIn("'仅 GD (不可秒)'", out)
            meta, _ = gd115.html_grab(out, "META")
            nodes, _ = gd115.html_grab(out, "NODES")
            self.assertEqual((meta["in115Files"], meta["onlyGdFiles"], meta["in115Bytes"]), (2, 1, 30))
            self.assertEqual(meta["specs"], {"in_115": 2, "only_gd": 1})
            self.assertEqual(nodes[0][8], 2)
            self.assertEqual(nodes[1][8], 2)
            self.assertEqual(nodes[1][7][1][4], 1)  # b.mkv 被标为 115 可秒
            self.assertEqual(len(nodes[2][7][0]), 4)  # c.mkv 保持仅GD
            self.assertIn("115可秒 66.7%", meta["cards"][0]["meta"])


class BatchOpsTest(unittest.TestCase):
    class FakeBatchClient:
        def __init__(self, conflict_fids=None, valid_cids=None):
            self.conflict_fids = set(conflict_fids or ())
            self.valid_cids = set(valid_cids or {0})
            self.mkdir_calls = []
            self.conflict_calls = []
            self.move_calls = []
            self.rename_calls = []
            self.delete_calls = []
            self.sample_calls = []
            self.verify_calls = []
            self._next_cid = 5000
            self._path_cids = {}

        def fs_makedirs_app(self, path, pid=0, app="chrome"):
            self.mkdir_calls.append((path, pid, app))
            key = (int(pid), path)
            if key not in self._path_cids:
                self._next_cid += 1
                self._path_cids[key] = self._next_cid
                self.valid_cids.add(self._next_cid)
            cid = self._path_cids[key]
            # 交替测试不同 115 返回字段格式
            if len(self.mkdir_calls) % 2 == 1:
                return {"state": True, "cid": cid}
            return {"state": True, "data": {"category_id": cid}}

        def fs_files(self, payload):
            cid = int(payload["cid"])
            self.verify_calls.append(cid)
            if cid not in self.valid_cids:
                return {"state": False, "error": "目录不存在"}
            return {"state": True, "data": []}

        def fs_move_check_conflict(self, fids, pid=0):
            ids = list(fids)
            self.conflict_calls.append((ids, int(pid)))
            hits = [{"fid": fid, "file_name": f"f_{fid}.mkv"} for fid in ids if str(fid) in self.conflict_fids]
            return {"state": True, "data": hits}

        def fs_move(self, payload, pid=0):
            self.move_calls.append((payload, pid))
            return {"state": True}

        def fs_rename(self, pairs):
            self.rename_calls.append(list(pairs))
            return {"state": True}

        def fs_delete(self, fids):
            self.delete_calls.append(list(fids))
            return {"state": True}

        def upload_file_sample(self, file, pid=0, filename="", dirname=""):
            self.sample_calls.append({"data": file, "pid": pid, "filename": filename, "dirname": dirname})
            return {"state": True, "data": {"pickcode": "pc_small"}}

    def test_ensure_dir_idempotent_and_cached(self):
        cli = self.FakeBatchClient()
        ops = gd115.P115BatchOps(cli, fast_limiter(), gd115.Pause(), sleep=lambda _: None)
        cid1 = ops.ensure_dir("/待删除//xiban-test/", pid=0)
        cid2 = ops.ensure_dir("待删除/xiban-test", pid=0)
        self.assertEqual(cid1, cid2)
        self.assertEqual(len(cli.mkdir_calls), 1)  # 命中缓存，不重复调 115
        self.assertEqual(ops.ensure_dir("", pid=77), 77)
        with self.assertRaises(ValueError):
            ops.ensure_dir("/".join(f"d{i}" for i in range(26)))

    def test_upload_small_uses_batch_ops_dir_cache(self):
        cli = self.FakeBatchClient()
        ops = gd115.P115BatchOps(cli, fast_limiter(), gd115.Pause(), sleep=lambda _: None)
        reader = FakeReader(b"subtitle")
        st1, _, _, _ = gd115.upload_small_one(
            cli, fast_limiter(), gd115.Pause(), reader, "Show/S01/a.srt", 8, None, 10, "dst", max_bytes=1024, batch_ops=ops
        )
        st2, _, _, _ = gd115.upload_small_one(
            cli, fast_limiter(), gd115.Pause(), reader, "Show/S01/b.nfo", 8, None, 10, "dst", max_bytes=1024, batch_ops=ops
        )
        self.assertEqual((st1, st2), ("uploaded", "uploaded"))
        self.assertEqual(len(cli.mkdir_calls), 1)
        self.assertEqual(cli.mkdir_calls[0], ("dst/Show/S01", 10, "chrome"))
        cid = cli.sample_calls[0]["pid"]
        self.assertEqual(cli.sample_calls[0]["dirname"], "")
        self.assertEqual(cli.sample_calls[1]["pid"], cid)
        self.assertEqual(cli.sample_calls[1]["dirname"], "")

    def test_batch_move_checks_conflict_and_skips_by_default(self):
        cli = self.FakeBatchClient(conflict_fids={"2"})
        ops = gd115.P115BatchOps(cli, fast_limiter(), gd115.Pause(), sleep=lambda _: None)
        res = ops.batch_move(["1", "2", "3", "2"], dst_path="待删除/洗版")
        self.assertEqual(res["requested"], 3)
        self.assertEqual(res["moved"], 2)
        self.assertEqual(res["skipped_conflicts"], ["2"])
        self.assertEqual(len(cli.mkdir_calls), 1)
        self.assertEqual(len(cli.conflict_calls), 1)
        self.assertEqual(cli.move_calls, [(["1", "3"], res["dst_cid"])])

    def test_batch_move_conflict_abort_and_policy(self):
        cli = self.FakeBatchClient(conflict_fids={"2"}, valid_cids={99})
        ops = gd115.P115BatchOps(cli, fast_limiter(), gd115.Pause(), sleep=lambda _: None)
        with self.assertRaises(gd115.BatchConflictError):
            ops.batch_move(["1", "2"], dst_cid=99, on_conflict="abort")
        self.assertEqual(cli.move_calls, [])

        res = ops.batch_move(["1", "2"], dst_cid=99, on_conflict="keep_both")
        self.assertEqual(res["moved"], 2)
        payload, _ = cli.move_calls[0]
        self.assertEqual(payload["pid"], 99)
        self.assertEqual(json.loads(payload["conflict_policy"]), {"2": {"action": "keep_both"}})

    def test_batch_move_rejects_nonexistent_dst_cid(self):
        cli = self.FakeBatchClient(valid_cids={0})
        ops = gd115.P115BatchOps(cli, fast_limiter(), gd115.Pause(), sleep=lambda _: None)
        with self.assertRaises(gd115.BatchError):
            ops.batch_move(["1"], dst_cid=99999)
        self.assertEqual(cli.move_calls, [])

    def test_batch_rename_global_chunking_and_ext_guard(self):
        cli = self.FakeBatchClient()
        ops = gd115.P115BatchOps(cli, fast_limiter(), gd115.Pause(), sleep=lambda _: None)
        pairs = [(str(i), f"Movie.{i}.1080p.mkv") for i in range(2050)]
        old_names = {str(i): f"Old.{i}.mkv" for i in range(2050)}
        old_names["0"] = "Movie.0.1080p.mkv"  # 同名跳过
        res = ops.batch_rename(pairs, old_names=old_names)
        self.assertEqual(res["unchanged"], 1)
        self.assertEqual(res["renamed"], 2049)
        self.assertEqual(res["chunks"], 3)
        self.assertEqual([len(c) for c in cli.rename_calls], [1000, 1000, 49])

        # 去掉扩展名会被拦截（防止 115 截断最后一个点号后的内容）
        with self.assertRaises(ValueError):
            ops.batch_rename([("1", "Movie.2024.1080p")], old_names={"1": "Movie.2024.1080p.mkv"})

    def test_batch_delete_chunking_and_dedupe(self):
        cli = self.FakeBatchClient()
        ops = gd115.P115BatchOps(cli, fast_limiter(), gd115.Pause(), sleep=lambda _: None)
        res = ops.batch_delete(["1", "2", "3", "2", "4", "5"], chunk_size=2)
        self.assertEqual(res["deleted"], 5)
        self.assertEqual(res["chunks"], 3)
        self.assertEqual(cli.delete_calls, [["1", "2"], ["3", "4"], ["5"]])

    def test_execute_plan_and_cli_offline_dry_run(self):
        plan = {
            "base_pid": 0,
            "mkdirs": ["待删除/洗版"],
            "renames": [{"fid": "10", "old_name": "a.mkv", "new_name": "b.mkv"}],
            "moves": [{"dst_path": "待删除/洗版", "fids": ["11", "12"]}],
            "deletes": ["13"],
        }
        cli = self.FakeBatchClient()
        ops = gd115.P115BatchOps(cli, fast_limiter(), gd115.Pause(), sleep=lambda _: None)
        res = ops.execute_plan(plan, dry_run=False)
        self.assertIn("待删除/洗版", res["mkdirs"])
        self.assertEqual(res["renames"]["renamed"], 1)
        self.assertEqual(res["moves"][0]["moved"], 2)
        self.assertEqual(res["deletes"]["deleted"], 1)
        # mkdirs 已缓存，moves 不再重复调 fs_makedirs_app
        self.assertEqual(len(cli.mkdir_calls), 1)

        with tempfile.TemporaryDirectory() as d:
            pf = Path(d, "plan.json")
            pf.write_text(json.dumps(plan, ensure_ascii=False), encoding="utf-8")
            # 默认 dry-run 不需要 115 cookie 也能离线预览
            rc = gd115.main(["batch", "plan", "--file", str(pf)])
            self.assertEqual(rc, 0)


class AutoReloginTest(unittest.TestCase):
    class FakeWorkClient:
        def __init__(self, cookie_str, responses=None, delete_responses=None):
            self.cookies_str = cookie_str
            self.user_id = gd115.parse_cookie_meta(cookie_str)[0] or "10001"
            self.user_key = "uk_test"
            self.responses = list(responses or [])
            self.delete_responses = list(delete_responses or [])
            self.updated = []

        def update_cookies(self, new_str):
            self.cookies_str = new_str
            self.updated.append(new_str)

        def upload_init(self, payload):
            return self.responses.pop(0)

        def fs_delete(self, fids):
            return self.delete_responses.pop(0)

    class FakeAuthClient:
        def __init__(self, auth_cookie_str, minted_cookie_str, calls):
            self.cookies_str = auth_cookie_str
            self.minted_cookie_str = minted_cookie_str
            self.calls = calls

        def login_another_app(self, app=None, replace=False):
            self.calls.append((app, replace is not False))
            if replace and hasattr(replace, "update_cookies"):
                replace.update_cookies(self.minted_cookie_str)
                return replace
            return AutoReloginTest.FakeWorkClient(self.minted_cookie_str)

    def test_parse_cookie_meta(self):
        self.assertEqual(
            gd115.parse_cookie_meta("CID=abc; UID=25879017_R1_1796390000; SEID=xyz"),
            ("25879017", "R1", "wechatmini"),
        )
        self.assertEqual(
            gd115.parse_cookie_meta("UID=25879017_O1_1796390000"),
            ("25879017", "O1", "qipad"),
        )

    def test_same_device_and_cross_account_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            work_p = Path(d, "work.txt")
            auth_p = Path(d, "auth.txt")
            # 同端防自踢（都是 R1 = wechatmini）
            work_p.write_text("UID=10001_R1_1; CID=a", encoding="utf-8")
            auth_p.write_text("UID=10001_R1_2; CID=b", encoding="utf-8")
            mgr = gd115.CookieReloginManager(work_p, auth_p, fatal_cls=gd115.FatalError)
            with self.assertRaises(gd115.FatalError):
                mgr.relogin(None)

            # 不同账号防串写
            auth_p.write_text("UID=99999_O1_2; CID=b", encoding="utf-8")
            mgr2 = gd115.CookieReloginManager(work_p, auth_p, fatal_cls=gd115.FatalError)
            with self.assertRaises(gd115.FatalError):
                mgr2.relogin(None)

    def test_rapid_and_batch_auto_relogin_with_generation_dedupe_and_cooldown(self):
        with tempfile.TemporaryDirectory() as d:
            work_p = Path(d, "work.txt")
            auth_p = Path(d, "auth.txt")
            work_p.write_text("UID=10001_R1_100; CID=old", encoding="utf-8")
            auth_p.write_text("UID=10001_O1_100; CID=auth", encoding="utf-8")
            minted = "UID=10001_R1_200; CID=fresh"
            auth_calls = []
            now = [100.0]

            mgr = gd115.CookieReloginManager(
                work_p,
                auth_p,
                client_factory=lambda s: self.FakeAuthClient(s, minted, auth_calls),
                fatal_cls=gd115.FatalError,
                cooldown_seconds=60.0,
                clock=lambda: now[0],
            )
            work_cli = self.FakeWorkClient(
                "UID=10001_R1_100; CID=old",
                responses=[{"status": 0, "statusmsg": "请重新登录"}, {"status": 2, "pickcode": "pc_ok"}],
                delete_responses=[{"state": False, "errno": 99, "error": "请重新登录"}, {"state": True}],
            )
            data = b"abcd" * 16
            h = sha1(data).hexdigest()
            st, _, pc, _ = gd115.rapid_one(
                work_cli, fast_limiter(), gd115.Pause(), FakeReader(data), "a.mkv", len(data), h, 0, "",
                relogin_mgr=mgr,
            )
            self.assertEqual((st, pc), ("ok", "pc_ok"))
            self.assertEqual(auth_calls, [("wechatmini", True)])
            self.assertEqual(work_p.read_text(encoding="utf-8"), minted)

            # 并发去重：如果其他线程拿着旧 generation=0 再调用 relogin，不重复调 login_another_app
            mgr.relogin(work_cli, seen_generation=0)
            self.assertEqual(len(auth_calls), 1)

            # 冷却期内用新 generation=1 再次失效 -> 立即报 FatalError 防死循环
            with self.assertRaises(gd115.FatalError):
                mgr.relogin(work_cli, seen_generation=1)

            # 冷却期过后，batch_delete 遇登录失效同样自动无感重登并重试成功
            now[0] += 120.0
            ops = gd115.P115BatchOps(work_cli, fast_limiter(), gd115.Pause(), fatal_cls=gd115.FatalError, relogin_mgr=mgr)
            res = ops.batch_delete(["1", "2"])
            self.assertEqual(res["deleted"], 2)
            self.assertEqual(len(auth_calls), 2)


class CD2CacheSyncTest(unittest.TestCase):
    def _make_cd2_db(self, path: Path):
        con = gd115.sqlite3.connect(str(path))
        con.executescript(
            """
            CREATE TABLE cached_item (id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL, path TEXT NOT NULL UNIQUE, insert_time INTEGER NOT NULL);
            CREATE TABLE files (id TEXT NOT NULL, parent_id INTEGER NOT NULL, name TEXT NOT NULL, file_type INTEGER NOT NULL,
                                size INTEGER NOT NULL, create_time INTEGER NOT NULL, access_time INTEGER NOT NULL, write_time INTEGER NOT NULL,
                                api_name TEXT NOT NULL, api_user TEXT NOT NULL, thumbnail_url TEXT, preview_url TEXT, file_hash TEXT,
                                custom_data TEXT, original_name TEXT NOT NULL, PRIMARY KEY (id, api_name, api_user));
            CREATE TABLE entry_properties (file_id TEXT NOT NULL, api_name TEXT NOT NULL, api_user TEXT NOT NULL,
                                           PRIMARY KEY (file_id, api_name, api_user));
            INSERT INTO cached_item(id, path, insert_time) VALUES
                (1, '/115', 1),
                (2, '/115/Movies', 1),
                (3, '/115/Movies/SubDir', 1),
                (4, '/115/Trash', 1);
            INSERT INTO files VALUES
                ('d_movies', 1, 'Movies', 3, 0, 1, 1, 1, '115open', '25879017', NULL, NULL, NULL, NULL, 'Movies'),
                ('d_trash',  1, 'Trash',  3, 0, 1, 1, 1, '115open', '25879017', NULL, NULL, NULL, NULL, 'Trash'),
                ('d_sub',    2, 'SubDir', 3, 0, 1, 1, 1, '115open', '25879017', NULL, NULL, NULL, NULL, 'SubDir'),
                ('f1',       2, 'a.mkv',  4, 100, 1, 1, 1, '115open', '25879017', NULL, NULL, NULL, NULL, 'a.mkv'),
                ('f2',       2, 'b.nfo',  4, 10,  1, 1, 1, '115open', '25879017', NULL, NULL, NULL, NULL, 'b.nfo'),
                ('f_sub',    3, 'c.mkv',  4, 200, 1, 1, 1, '115open', '25879017', NULL, NULL, NULL, NULL, 'c.mkv'),
                ('f2',       2, 'other.nfo', 4, 10, 1, 1, 1, '115open', '325636666', NULL, NULL, NULL, NULL, 'other.nfo');
            INSERT INTO entry_properties VALUES ('f2', '115open', '25879017'), ('f2', '115open', '325636666');
            """
        )
        con.commit()
        con.close()

    def test_cd2_sync_delete_rename_move_and_account_isolation(self):
        with tempfile.TemporaryDirectory() as d:
            db = Path(d, "dir_cache.sqlite")
            self._make_cd2_db(db)
            cli = BatchOpsTest.FakeBatchClient(valid_cids={0})
            cli.fs_files = lambda payload: {"state": True, "data": []}
            sync = gd115.CD2CacheSync(db, api_user="25879017")
            ops = gd115.P115BatchOps(cli, fast_limiter(), gd115.Pause(), cd2_sync=sync, sleep=lambda _: None)

            # 1) 删除 f2：只删 25879017 账号，不影响 325636666 账号同 fid 记录
            ops.batch_delete(["f2"])
            con = gd115.sqlite3.connect(str(db))
            self.assertEqual(con.execute("SELECT COUNT(*) FROM files WHERE id='f2' AND api_user='25879017'").fetchone()[0], 0)
            self.assertEqual(con.execute("SELECT COUNT(*) FROM files WHERE id='f2' AND api_user='325636666'").fetchone()[0], 1)
            self.assertEqual(con.execute("SELECT COUNT(*) FROM entry_properties WHERE file_id='f2' AND api_user='25879017'").fetchone()[0], 0)
            self.assertEqual(con.execute("SELECT COUNT(*) FROM entry_properties WHERE file_id='f2' AND api_user='325636666'").fetchone()[0], 1)

            # 2) 改名文件 f1 与目录 d_sub（级联更新 cached_item.path）
            ops.batch_rename([("f1", "a_new.mkv"), ("d_sub", "SubDirNew")])
            self.assertEqual(con.execute("SELECT name, original_name FROM files WHERE id='f1'").fetchone(), ("a_new.mkv", "a_new.mkv"))
            self.assertEqual(con.execute("SELECT path FROM cached_item WHERE id=3").fetchone()[0], "/115/Movies/SubDirNew")

            # 3) 移动 f1 与目录 d_sub 到已缓存目标 d_trash（更新 parent_id 与 cached_item.path）
            sync.sync_move(["f1", "d_sub"], "d_trash")
            self.assertEqual(con.execute("SELECT parent_id FROM files WHERE id='f1'").fetchone()[0], 4)
            self.assertEqual(con.execute("SELECT path FROM cached_item WHERE id=3").fetchone()[0], "/115/Trash/SubDirNew")

            # 4) 删除目录 d_sub：级联清除子树文件 f_sub 与 cached_item
            ops.batch_delete(["d_sub"])
            self.assertEqual(con.execute("SELECT COUNT(*) FROM files WHERE id IN ('d_sub', 'f_sub')").fetchone()[0], 0)
            self.assertEqual(con.execute("SELECT COUNT(*) FROM cached_item WHERE id=3").fetchone()[0], 0)
            con.close()


class CliTest(unittest.TestCase):
    def test_rate_cap(self):
        with self.assertRaises(SystemExit):
            gd115.main(["run", "--src", "x", "--rate", "6"])

    def test_batch_rate_cap_and_move_dst_required(self):
        with self.assertRaises(SystemExit):
            gd115.main(["batch", "delete", "--fid", "1", "--rate", "6"])
        with self.assertRaises(SystemExit):
            gd115.main(["batch", "move", "--fid", "1"])

    def test_bad_skip_below(self):
        with self.assertRaises(SystemExit):
            gd115.main(["run", "--src", "x", "--skip-below", "huge"])

    def test_bad_auto_clean_below(self):
        with self.assertRaises(SystemExit):
            gd115.main(["run", "--src", "x", "--auto-clean-below", "bad"])

    def test_auto_clean_requires_explicit_clean_root(self):
        with self.assertRaises(SystemExit):
            gd115.main(["run", "--src", "x", "--dst-path", "personal/test", "--auto-clean-below", "2T"])

    def test_bad_upload_small_max(self):
        with self.assertRaises(SystemExit):
            gd115.main(["run", "--src", "x", "--upload-small-max", "bad"])


if __name__ == "__main__":
    unittest.main()
