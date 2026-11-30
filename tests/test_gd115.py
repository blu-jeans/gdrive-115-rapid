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
    def __init__(self, responses):
        self.responses = list(responses)
        self.payloads = []

    def upload_init(self, payload):
        self.payloads.append(payload)
        r = self.responses.pop(0)
        if isinstance(r, Exception):
            raise r
        return r


class FakeReader:
    def __init__(self, data: bytes):
        self.data = data
        self.calls = []

    def read(self, path, rng):
        self.calls.append((path, rng))
        a, b = map(int, rng.split("-"))
        return self.data[a:b + 1]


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


class CliTest(unittest.TestCase):
    def test_rate_cap(self):
        with self.assertRaises(SystemExit):
            gd115.main(["run", "--src", "x", "--rate", "6"])

    def test_bad_skip_below(self):
        with self.assertRaises(SystemExit):
            gd115.main(["run", "--src", "x", "--skip-below", "huge"])


if __name__ == "__main__":
    unittest.main()
