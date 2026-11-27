#!/usr/bin/env python3
"""115 扫码登录：新开一个登录端，cookie 写入本地文件（权限 600）。

115 每种登录端（app）同一时间只保留一个会话，用已在使用的端扫码，会把原来那个端挤下线。
所以请选一个你平时没在用的端，例如 wechatmini、harmony、os_linux。

用法:
  login115.py                    # 默认 --app wechatmini
  login115.py --app os_linux --out ~/.config/gdrive-115-rapid/cookies-115.txt
"""
from __future__ import annotations

import argparse
import os
import sys
import time
import warnings
from pathlib import Path

warnings.filterwarnings("ignore")

XDG_CONFIG = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")
DEFAULT_OUT = Path(os.environ.get("GD115_COOKIE") or XDG_CONFIG / "gdrive-115-rapid" / "cookies-115.txt")

# p115client 支持的扫码登录端（app 名 -> 说明）
APPS = {
    "web": "115生活_网页端", "desktop": "115浏览器", "ios": "115生活_苹果端", "115ios": "115_苹果端",
    "android": "115生活_安卓端", "115android": "115_安卓端", "ipad": "115生活_苹果平板端",
    "115ipad": "115_苹果平板端", "tv": "115生活_安卓电视端", "apple_tv": "115生活_苹果电视端",
    "qandroid": "115管理_安卓端", "qios": "115管理_苹果端", "qipad": "115管理_苹果平板端",
    "os_windows": "115生活_Windows端", "os_mac": "115生活_macOS端", "os_linux": "115生活_Linux端",
    "wechatmini": "115生活_微信小程序端", "alipaymini": "115生活_支付宝小程序", "harmony": "115_鸿蒙端",
}


def print_qr(text: str) -> None:
    try:
        from qrcode import QRCode
    except ImportError:
        return
    qr = QRCode(border=1)
    qr.add_data(text)
    qr.print_ascii(tty=sys.stdout.isatty(), invert=True)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--app", default="wechatmini", choices=sorted(APPS),
                    help="绑定的登录端，不要选你正在用的端（默认 wechatmini）")
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT, help=f"cookie 保存位置（默认 {DEFAULT_OUT}）")
    ap.add_argument("--timeout", type=int, default=300, help="等待扫码的秒数（默认 300）")
    args = ap.parse_args()

    try:
        from p115client import P115Client
    except ImportError:
        print("未安装 p115client：请在 Python 3.12+ 的虚拟环境中执行 pip install -r requirements.txt")
        return 1

    token = P115Client.login_qrcode_token()["data"]
    uid = token["uid"]
    qr_text = token.get("qrcode") or f"https://115.com/scan/dg-{uid}"
    print(f"登录端：{args.app}（{APPS[args.app]}）")
    print("用 115 App 扫描下面的二维码并确认登录；终端显示不全时，用浏览器打开这个二维码图片：")
    print(f"  https://qrcodeapi.115.com/api/1.0/web/1.0/qrcode?uid={uid}\n", flush=True)
    print_qr(qr_text)

    deadline = time.time() + args.timeout
    scanned = False
    while time.time() < deadline:
        try:
            st = P115Client.login_qrcode_scan_status(token)["data"].get("status")
        except Exception:  # noqa: BLE001
            time.sleep(1)
            continue
        if st == 1 and not scanned:
            scanned = True
            print("已扫码，请在手机上确认…", flush=True)
        elif st == 2:
            break
        elif st in (-1, -2):
            print("二维码已过期或已取消，请重新运行", flush=True)
            return 2
        time.sleep(1)
    else:
        print("等待扫码超时", flush=True)
        return 2

    resp = P115Client.login_qrcode_scan_result(uid, app=args.app)
    cookies = (resp.get("data") or {}).get("cookie")
    if not cookies:
        print(f"登录失败 state={resp.get('state')} errno={resp.get('errno')} error={resp.get('error')}", flush=True)
        return 3
    cookie_str = "; ".join(f"{k}={v}" for k, v in cookies.items())
    args.out.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(args.out, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(cookie_str)
    os.chmod(args.out, 0o600)
    print(f"登录成功 user_id={P115Client(cookie_str).user_id}，cookie 已保存到 {args.out}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
