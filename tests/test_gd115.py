"""gd115.py 单元测试：只 mock 115 客户端与 Google 读取，测试真实实现。

运行：python -m unittest discover -s tests -v
"""
import argparse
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
        (st, _msg, pc), reader = self.run_one(c)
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
        (st, _msg, pc), reader = self.run_one(c)
        self.assertEqual((st, pc), ("ok", "pc2"))
        self.assertEqual(reader.calls, [("Show/S01/e01.mkv", "1000-1999")])
        second = c.payloads[1]
        self.assertEqual(second["sign_key"], "k1")
        self.assertEqual(second["sign_val"], sha1(self.data[1000:2000]).hexdigest().upper())
        self.assertNotIn("sign_key", c.payloads[0])

    def test_not_instant_never_uploads(self):
        c = FakeClient([{"status": 1, "bucket": "x", "object": "y"}])
        (st, msg, pc), _ = self.run_one(c)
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
        st, msg, _ = gd115.rapid_one(c, fast_limiter(), pause, FakeReader(self.data),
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
        (st, msg, _), _ = self.run_one(c)
        self.assertEqual(st, "error")
        self.assertIn("413", msg)

    def test_transient_exception_retried(self):
        gd115.time.sleep, orig = (lambda _s: None), gd115.time.sleep
        try:
            c = FakeClient([RuntimeError("401"), {"status": 2}])
            (st, _, _), _ = self.run_one(c)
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


class CliTest(unittest.TestCase):
    def test_rate_cap(self):
        with self.assertRaises(SystemExit):
            gd115.main(["run", "--src", "x", "--rate", "6"])


if __name__ == "__main__":
    unittest.main()
