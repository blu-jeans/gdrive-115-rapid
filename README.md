# gdrive-115-rapid

> 基于 [ResidualBlood/gdrive-115-rapid](https://github.com/ResidualBlood/gdrive-115-rapid) 独立维护的增强版。

把 Google Drive（个人盘或团队盘）里的视频文件**只用秒传**转存到 115 网盘，并支持元数据小文件直传、小号自动清空间测 PB 级大库，以及目录清单 HTML 的 `115` 可秒标签与统计刷新。

- **视频只走秒传**：能秒传的直接在 115 落地，目录结构与 Google 保持一致；不能秒传的**不上传任何数据**，立即跳过并记录到清单。
- **元数据/小文件可选直传（`--upload-small`）**：对 `.nfo`、字幕（`.srt`/`.ass`/`.sup` 等）、海报（`.jpg`/`.png`）等附属小文件可直接下载并直传 115，不走秒传接口。
- **小号测大库自动清空间（`--auto-clean-below`）**：低于空间阈值或遇到 `code=410` 时，自动删除白名单测试目录并清空回收站，支持 PB 级全库无人值守验证，并支持 `--skip-sha1-file` 跳过 115 已有存量。
- **HTML 115 标签与统计更新（`html --update-tags`）**：一键将目录清单 HTML 中的可秒文件打上简洁 `115` 标签，刷新顶部总览/分库统计卡片，并可选保留每行一键复制完整秒传参数按钮。
- **115 原生批量操作（`batch` / `batch115.P115BatchOps`）**：基于 `p115client 0.0.9.7.8.3` 封装 `fs_makedirs_app`、`fs_move` + `fs_move_check_conflict`、`fs_rename`（跨目录全局每批 1,000）与 `fs_delete`，替代低效的逐个 FUSE 挂载重命名/移动/删除，内置全局限速、串行互斥锁、冲突预检与防悬空节点保护。
- **双 Cookie 无人值守自动重登（`--auth-cookie`）**：基于 `p115client.login_another_app`，用独立闲置设备端的母 cookie 为工作端无感续签新 cookie 并 `0600` 原子回写磁盘，支持并发去重、异端防自踢校验与冷却防死循环。
- **全程不下载大视频**：SHA1 由 Google Drive 直接提供；115 要求二次校验时，只读取它指定的一小段字节（通常几十到几百 KB）。

## 工作原理

```
Google Drive ──(rclone lsjson：路径/大小/SHA1，一次性拉取)──> 本地 SQLite 快照
                                                                 │
                     ┌───────────────────────────────────────────┘
                     ▼
        115 initupload（fileid=SHA1, filesize, path）
          ├─ status 2 → 秒传成功，记 ok
          ├─ status 7 → 115 指定一个字节范围 → rclone 从 Google 按范围读取
          │             → 计算 SHA1 后再次提交 → 通常返回 2
          └─ status 1 → 需要真实上传 → 放弃，记 not_instant
```

- 115 端调用的是 115 客户端接口，基于 [p115client](https://github.com/ChenyangGao/p115client)，用扫码得到的 cookie 登录，**不需要申请 115 开放平台**。
- 115 的所有调用全局限速，默认每秒最多 3 次（上限 5 次）。
- 进度保存在 SQLite 中，中断后重新执行会从中断处继续。

## 环境要求

| 依赖 | 说明 |
|---|---|
| Python ≥ 3.12 | p115client 要求 |
| [rclone](https://rclone.org/downloads/) | 建议使用最新版（已在 v1.76.0 上验证） |
| Google Cloud 账号 | 用于创建自己的 OAuth 客户端（必需，见下文） |
| 115 账号 + 手机 App | 用于扫码登录 |

已在 Linux 上验证；macOS 应该可以直接用，Windows 未验证（命令中的 `.venv/bin/python` 要换成 `.venv\Scripts\python`）。

## 安装

```bash
git clone https://github.com/blu-jeans/gdrive-115-rapid.git
cd gdrive-115-rapid
python3 -m venv .venv            # 或 uv venv .venv
.venv/bin/pip install -r requirements.txt
```

安装 rclone：

```bash
curl https://rclone.org/install.sh | sudo bash   # Linux/macOS，其他方式见 rclone 官网
rclone version
```

## 第 1 步：创建 Google OAuth 客户端（必需）

rclone 自带的公共 client_id 是所有用户共享的，配额经常被打满（日志中出现 `403 rateLimitExceeded`，扫描和读取会非常慢），并且 **rclone 官方已宣布它会在 2026 年停用**。请务必创建自己的客户端：

1. 打开 [Google Cloud Console](https://console.cloud.google.com/)，新建一个项目（名字随意）。
2. 进入 **API 和服务 → 库**，搜索 `Google Drive API`，点击 **启用**。
3. 进入 **Google Auth Platform**（或"API 和服务 → OAuth 同意屏幕"），点击 **开始**：
   - 应用名称：随意，如 `gd115`；用户支持邮箱：填自己的邮箱。
   - 受众（Audience）：选 **外部（External）**。
   - 联系信息：填自己的邮箱，同意条款后创建。
4. **受众（Audience）** 页面 → **添加用户**，把要访问网盘的 Google 账号加为测试用户。
5. **客户端（Clients）** 页面 → **创建客户端**：应用类型选 **桌面应用（Desktop app）**，创建后记下 **客户端 ID** 和 **客户端密钥**。
6. 回到 **受众** 页面，点击 **发布应用（PUBLISH APP）**。
   - 不发布、保持"测试"状态也能用，但授权每 7 天会失效，需要重新授权。
   - 发布后不需要提交 Google 审核（个人使用、少于 100 个用户可免审核），授权时会看到"Google 尚未验证此应用"，点 **高级 → 继续前往** 即可。
   - 如果"发布应用"按钮是灰的：到 **品牌塑造（Branding）** 填写应用首页和隐私政策链接（可以用 GitHub Pages 页面），保存后再发布。

> 本工具对 Google **只需要只读权限**（`drive.readonly`），不会修改你的 Google 文件。

## 第 2 步：配置 rclone remote

下面以 remote 名 `gd` 为例（脚本默认使用 `gd`，可用 `--remote` 改）。

### 2.1 有浏览器的电脑

```bash
rclone config create gd drive \
  client_id=<你的客户端ID> client_secret=<你的客户端密钥> \
  scope=drive.readonly
```

命令会自动打开浏览器，登录 Google 账号并同意授权即可。

### 2.2 没有浏览器的服务器

在服务器上运行交互式配置：

```bash
rclone config
```

依次选择：`n` 新建 → 名字 `gd` → 类型 `drive` → 填 `client_id` 和 `client_secret` → scope 选 `drive.readonly` → 其他保持默认 → 问到 **Use web browser to automatically authenticate?** 时选 **`n`**。

rclone 会给出一条 `rclone authorize "drive" "eyJ..."` 命令。到任意一台装了 rclone、有浏览器的电脑上执行这条命令，完成授权后把输出的 token 粘贴回服务器即可。

### 2.3 团队盘（Shared Drive）

源文件在团队盘里时，需要把 remote 绑定到该团队盘：

```bash
rclone backend drives gd:                   # 列出你能访问的团队盘及其 ID
rclone config update gd team_drive=<团队盘ID>
```

也可以不改配置，在运行脚本时加 `--drive-id <团队盘ID>`。源文件在"我的云端硬盘"里则跳过这一步。

### 2.4 已有 remote 改用自己的客户端

如果之前已经用公共 client_id 建过 remote，不用重建，更新后重新授权即可：

```bash
rclone config update gd client_id=<你的客户端ID> client_secret=<你的客户端密钥>
rclone config reconnect gd:
```

### 2.5 验证

```bash
rclone lsf gd: --max-depth 1
rclone lsjson gd: --drive-root-folder-id <文件夹ID> --max-depth 1 --hash --hash-type sha1
```

第二条命令的输出中，文件应带有 `"Hashes":{"sha1":"..."}`。

## 第 3 步：115 扫码登录

```bash
.venv/bin/python login115.py --app wechatmini
```

终端会显示二维码和二维码图片链接，用 115 App 扫码并确认。cookie 保存到 `~/.config/gdrive-115-rapid/cookies-115.txt`（权限 600）。

**关于 `--app`（登录端）**：115 的每种登录端同一时间只保留一个会话。如果用你正在用的端扫码（比如你的手机 App、或者其他工具已经占用的端），原来的那个会被挤下线。请选一个**没有在用**的端：

| `--app` | 显示为 |
|---|---|
| `wechatmini`（默认） | 115生活_微信小程序端 |
| `alipaymini` | 115生活_支付宝小程序 |
| `harmony` | 115_鸿蒙端 |
| `os_linux` / `os_mac` / `os_windows` | 115生活 Linux / macOS / Windows 端 |
| `tv` / `apple_tv` | 115生活 安卓电视端 / 苹果电视端 |

完整列表见 `login115.py --help`。cookie 失效后，脚本默认会提示并停止，重新扫码即可；**如需真正无人值守自动重登**，可准备一母一子两个**不同设备端**的 cookie：

```bash
# 1. 母 cookie（鉴权专用，几乎不发业务请求，例如 qipad / harmony）
.venv/bin/python login115.py --app qipad --out ~/.config/gdrive-115-rapid/cookies-115-auth.txt

# 2. 工作 cookie（业务专用，例如 wechatmini / os_linux，必须与母 cookie 不同端！）
.venv/bin/python login115.py --app wechatmini --out ~/.config/gdrive-115-rapid/cookies-115.txt
```

后续运行 `run` 或 `batch` 时传入 `--auth-cookie ~/.config/gdrive-115-rapid/cookies-115-auth.txt`（或设置环境变量 `GD115_AUTH_COOKIE`）：
- 启动校验或运行中途一旦工作 cookie 失效，自动调用 `login_another_app` 从母 cookie 无感签发新的工作 cookie 并 `0600` 原子回写，随后无缝重试当前请求；
- 内置防踩坑保护：若母 cookie 与目标工作端是**同一个设备端**（`ssoent` 相同），或不属于同一 115 账号，会直接拒绝执行（避免同端签发 60 秒内把母 cookie 自己挤下线）；多线程并发失效仅触发一次签发，且带 60 秒冷却防死循环。
- 也可随时手动/脚本触发一次续登：`gd115.py batch relogin --auth-cookie ~/.config/gdrive-115-rapid/cookies-115-auth.txt`。

## 第 4 步：使用

`--src` 支持以下写法：

| 写法 | 示例 |
|---|---|
| 文件夹链接 | `https://drive.google.com/drive/u/1/folders/1AbC...` |
| 文件夹 ID | `1AbC...`（也可写成 `id:1AbC...`） |
| remote 内路径 | `Movies/2024`（容易被误判时写成 `path:Movies/2024`） |

115 目标目录：

- `--dst-cid`：115 目录 ID，默认 `0`（根目录）。目录 ID 可以从 115 网页版地址栏的 `cid=` 参数获取。
- `--dst-path`：在 `dst-cid` 下的相对路径，例如 `备份/剧集`。路径不存在时 115 会自动创建，Google 中的子目录结构原样保留。

### 4.1 扫描（一次性拉取清单）

```bash
.venv/bin/python gd115.py scan --src "https://drive.google.com/drive/folders/<文件夹ID>"
```

输出示例：

```
[scan] 37.2s files=1234 size=2048.00GiB new=1234 changed=0 no_sha1=3 missing_since_last=0 db=~/.local/state/gdrive-115-rapid/<文件夹ID>.db
```

- 可以重复执行：新增文件加入待处理；大小或 SHA1 有变化的文件重新处理；源中已删除的文件不再处理。
- 过滤：`--include '*.mkv' --include '*.mp4'`、`--exclude '*.nfo'`、`--min-size 1M`（规则与 rclone 过滤规则相同）。
- 目录特别大时可以试试 `--fast-list`。

### 4.2 试跑

```bash
.venv/bin/python gd115.py run --src <文件夹ID> --dst-path "备份/剧集" --limit 20 -v
```

### 4.3 正式运行

```bash
.venv/bin/python gd115.py run --src <文件夹ID> --dst-path "备份/剧集"
```

- 运行中按 `Ctrl+C`：等在途请求结束后停止；连按两次强制退出。重新执行同一命令即可续跑。
- 出错的文件重试：`--retry-errors`；之前不能秒传的文件再试一次：`--retry-not-instant`（115 上可能已有别人上传过）。
- 每行输出末尾的 `t=a/b/c` 是耗时（秒）：第一次 115 请求 / Google 范围读取 / 第二次 115 请求。
- 字幕、nfo、海报等附属小文件默认直接跳过（不调用 115，状态记为 `skipped`），见 `--skip-ext` / `--skip-below`。
- **元数据/小文件直传模式（`--upload-small`）**：加上 `--upload-small` 后，命中 `--skip-ext`（如 `nfo,srt,ass,jpg,png`）或小于 `--skip-below` 且不超过 `--upload-small-max`（默认 `20M`）的小文件不再跳过，也不走秒传接口，而是通过本地 `rclone serve http` 拉取后直接调用 115 直传接口（`upload_file_sample`）上传到对应子目录，状态记为 `uploaded`（即使 Google 未提供 SHA1 的小元数据文件也能直接上传）。
- **小号自动清空间 & 精准清回收站（`--auto-clean-below`）**：用小空间账号批量测试 PB 级大库是否可秒传时，可开启：
  ```bash
  .venv/bin/python gd115.py run --src <文件夹ID> --dst-path "测试库/剧集" \
    --auto-clean-below 2T --clean-root "测试库" --recycle-pass-file ~/.config/gdrive-115-rapid/rb-pass.txt --clean-every 500
  ```
  - **强制显式白名单**：必须显式传入 `--clean-root`（绝不隐式截取 `--dst-path`，防止误删已有个人目录）。
  - **精准删除回收站条目**：回收站仅按本次删掉的目录名、父目录 `cid` 与删除时间戳匹配对应 `tid` 精准永久删除，**绝不清空用户回收站里的其他个人文件**。
  - **单密码防锁死 + 全链路限速**：安全密码只支持通过 `--recycle-pass-file` 或 `GD115_RECYCLE_PASS` 提供单个密码（密码错误立即报错停止，不轮询试探）；所有查空间、删目录与回收站调用全部纳入全局 `--rate` 限速器。
- **跳过 115 已有文件（`--skip-sha1-file`）**：传入已有 115 SHA1 清单（`.json` / `.json.gz` / 每行一个 SHA1 的 `.txt`），命中即标为 `in_115` 跳过，避免重复验证。
- 每处理完一个文件，立即把完整秒传参数记入状态库的 `rapid_log` 表，并追加到状态库旁的 `<库名>.rapid.jsonl`：

```json
{"ts": "2026-11-30T21:40:12+0800", "src_path": "Show/S01/e01.mkv", "status": "ok", "msg": "t=0.4/1.2/0.3",
 "pickcode": "abc123", "api": "https://uplb.115.com/4.0/initupload.php",
 "upload_init": {"filename": "e01.mkv", "fileid": "<SHA1 大写>", "filesize": 123, "target": "U_1_<cid>",
                 "path": "备份/剧集/Show/S01", "sign_key": "...", "sign_val": "..."},
 "sign_check": "1000-1999", "first": {"status": 7, "statuscode": 701}, "resp": {"status": 2, "pickcode": "abc123"}}
```

  `upload_init` 是最终提交给 115 的业务参数（二次校验时含 `sign_key` / `sign_val`）；`userid`、`userkey`、签名等账号相关参数不记录。

### 4.4 查看结果

```bash
.venv/bin/python gd115.py report --src <文件夹ID>
```

```
status         count       GiB
error              0      0.00
no_hash            3      0.01
not_instant       12     35.20
ok              1219   2012.79
CSV -> ~/.local/state/gdrive-115-rapid/<文件夹ID>
```

导出的 CSV（UTF-8 BOM，可以直接用 Excel 打开）：

| 文件 | 内容 |
|---|---|
| `ok.csv` | 秒传成功的文件 |
| `uploaded.csv` | 通过 `--upload-small` 直接上传成功的元数据/小文件 |
| `in_115.csv` | 命中 `--skip-sha1-file` 已知存在于 115 而跳过的文件 |
| `not_instant.csv` | 115 没有、需要真实上传的文件（**默认不上传**，可用其他方式处理） |
| `error.csv` | 出错的文件及原因 |
| `no_hash.csv` | Google 没有提供 SHA1 的文件（Google 文档、表格、快捷方式等），无法秒传 |
| `skipped.csv` | 按 `--skip-ext` / `--skip-below` 跳过的附属小文件 |

### 4.5 在目录清单 HTML 上更新 115 标签 / 统计与一键复制秒传参数

如果有内嵌 `const NODES = [...]` 数据的目录清单 HTML（文件条目含 SHA1），可以一键更新 115 可秒标签、刷新顶部整体统计，并可选加上每行的“秒”按钮：

```bash
# 仅加“秒”复制按钮（默认行为）
.venv/bin/python gd115.py html --in 清单.html --out 清单.rapid.html [--db a.db --db b.db] [--dst-cid <cid>]

# 更新 115 可秒标签（将 GD+115 改为简洁的 115 标签）并重算整体统计卡片
.venv/bin/python gd115.py html --in 清单.html --out 清单.115.html \
  --update-tags [--extra-115-sha1 cd2_sha1.json.gz] [--no-rapid-btn]
```

- 不传 `--db` 时读取 `--state-dir` 下全部状态库；只读本地文件，不访问 115 或 Google。
- 开启 `--update-tags` 后，会汇总状态库内所有 `ok` / `in_115` / `uploaded` 以及 `--extra-115-sha1` 里的 SHA1，把所有可秒文件打上简洁的 `115` 标签（目录为 `115 全可秒` / `115 x/y (z%)`），同步刷新 `META` 总览卡片、分库卡片与快捷筛选计数（`115 可秒` / `仅 GD (不可秒)`），且自动解除卡片副标题单行截断。
- 默认同时保留每个带 SHA1 文件的“秒”按钮，点击复制完整秒传参数 JSON（绿=已秒传，橙=不能秒传，红=出错，灰=未跑）；如只需要更新标签与统计可加 `--no-rapid-btn`。

### 4.6 115 原生批量操作（`batch` / Python `P115BatchOps`）

基于 `p115client 0.0.9.7.8.3` 原生批量接口封装（[batch115.py](batch115.py)），适合洗版、补库整理、批量归档等高频文件操作，效率远高于通过 CD2/FUSE 挂载逐个移动/改名/删除：

| 接口 | 能力与内置保护 | 典型用途 |
|---|---|---|
| `fs_makedirs_app` (`batch mkdirs` / `ensure_dir`) | 一次调用建好整条多级路径（最多 25 级），目录已存在时幂等返回原 `cid`，带本地线程安全缓存 | 替代 `fs_dir_getid` 查/建目录，每个目录省 1 次调用并避开 405 拦截；已自动用于 `--upload-small` 小文件直传 |
| `fs_move_check_conflict` + `fs_move` (`batch move` / `batch_move`) | 同目标目录单批最多移动 **50,000** 个 ID；强制串行执行（不并发）；默认先校验目标目录存在（防悬空节点）并先查同名冲突（默认 `skip` 防覆盖，也支持 `abort` / `keep_both` / `merge` / `replace`） | 洗版归档、按目标目录分组批量移动 |
| `fs_rename` (`batch rename` / `batch_rename`) | **跨目录全局攒批**，默认每批 **1,000** 个一次提交；提供原名时自动校验保留扩展名，防止 115 截断最后一个 `.` 后的内容 | 剧集补库 / 批量规范命名 |
| `fs_delete` (`batch delete` / `batch_delete`) | 强制串行批量删除（默认每批 **200**，跨目录散删实测每批约 5s 最稳不超时；`batch` 默认 socket 超时 120s，带分批进度打印，与移动/回收站共用互斥锁） | 批量删除洗版旧文件、清理散落 NFO |

> 说明：刻意**不使用** `tool.batch_mkdir`（其底层仅并发调用单目录接口，易突破 115 每秒 3 次限速）以及 `fs_rename_set_names` / `fs_rename_reset_names`（网页规则模拟接口，`fs_rename` 已够用）。

命令行示例（`move` / `rename` / `delete` / `plan` **默认仅 dry-run 预览**，确认无误再加 `--apply` 执行）：

```bash
# 1. 一次建好多级目录并幂等获取 cid
.venv/bin/python gd115.py batch mkdirs --path "待删除/xiban-test" --path "剧集/2026/新番"

# 2. 批量移动到同一目标目录（默认先 fs_move_check_conflict 跳过同名冲突）
.venv/bin/python gd115.py batch move --dst-path "待删除/洗版" --fids-file move_ids.txt --apply

# 3. 跨目录全局攒批改名（每 1,000 个一次请求；JSON 支持 dict / [[fid,name]] / [{fid,old_name,new_name}]）
.venv/bin/python gd115.py batch rename --map-file rename.json --apply

# 4. 串行批量删除（若本机使用 CloudDrive2 永久缓存，可附加 --cd2-db 自动回写同步）
.venv/bin/python gd115.py batch delete --fids-file delete_ids.txt --apply
.venv/bin/python gd115.py batch delete --fids-file delete_ids.txt --cd2-db /root/Waytech/CloudDrive2/dir_cache.sqlite --apply

# 5. 一键执行结构化批量计划（按 mkdirs -> renames -> moves -> deletes 顺序）
.venv/bin/python gd115.py batch plan --file wash_plan.json          # 先离线预览
.venv/bin/python gd115.py batch plan --file wash_plan.json --apply  # 确认后执行
```

Python 脚本中直接复用（例如读取 CD2 `dir_cache.sqlite` 里的 115 `file_id` 后直接调原生批量接口）：

```python
from pathlib import Path
from gd115 import P115BatchOps, Pause, RateLimiter, load_client

client = load_client(Path("~/.config/gdrive-115-rapid/cookies-115.txt").expanduser())
ops = P115BatchOps(client, RateLimiter(3.0), Pause())

cid = ops.ensure_dir("待删除/洗版")                                  # fs_makedirs_app + 缓存
ops.batch_rename(pairs, old_names=old_map)                           # 全局每批 1000 个
ops.batch_move(move_fids, dst_cid=cid, on_conflict="skip")           # 先查冲突再串行移动
ops.batch_delete(delete_fids)                                        # 串行批量删除
```

## 参数一览

通用参数（`scan` / `run` / `report`）：

| 参数 | 默认 | 说明 |
|---|---|---|
| `--src` | 必填 | Google 源目录 |
| `--remote` | `gd` | rclone remote 名 |
| `--drive-id` | 空 | 团队盘 ID，覆盖 remote 中的 `team_drive` |
| `--state-dir` | `~/.local/state/gdrive-115-rapid` | 状态库目录，也可用环境变量 `GD115_STATE_DIR` |
| `--db` | 空 | 直接指定状态库文件 |

`run` 参数：

| 参数 | 默认 | 说明 |
|---|---|---|
| `--dst-cid` | `0` | 115 目标目录 ID |
| `--dst-path` | 空 | 目标相对路径，自动创建 |
| `--cookie` | `~/.config/gdrive-115-rapid/cookies-115.txt` | 115 工作 cookie 文件，也可用环境变量 `GD115_COOKIE` |
| `--auth-cookie` | 空 | 115 母 cookie 文件（可用环境变量 `GD115_AUTH_COOKIE`），工作 cookie 失效时自动无感续登 |
| `--relogin-app` | 自动识别 | 自动重登目标工作端（留空自动从原工作 cookie `UID` 解析，必须与母 cookie 不同端） |
| `--rate` | `3` | 115 调用次数上限（次/秒），最大 5 |
| `--workers` | `4` | 并发数 |
| `--limit` | `0`（不限） | 本次最多处理多少个文件 |
| `--retry-errors` | 关 | 重试之前出错的文件 |
| `--retry-not-instant` | 关 | 重试之前不能秒传的文件 |
| `--max-consec-errors` | `20` | 连续出错多少个就停止 |
| `--skip-ext` | `nfo,srt,ass,ssa,sub,idx,sup,vtt,jpg,jpeg,png,webp` | 跳过或直传的扩展名，传空串关闭 |
| `--skip-below` | `1M` | 小于该大小的文件跳过或直传，`0` 关闭 |
| `--upload-small` | 关 | 对命中 `--skip-ext` 或小于 `--skip-below` 的元数据/小文件直接下载上传（不走秒传） |
| `--upload-small-max` | `20M` | `--upload-small` 单文件体积上限，防止大文件误走直传 |
| `--skip-sha1-file` | 空 | 115 已有 SHA1 清单（`.json`/`.json.gz`/`.txt`，可重复），命中标 `in_115` 跳过 |
| `--auto-clean-below` | `0`（关） | 剩余空间低于该阈值（如 `2T`）或遇 `410` 时自动清理显式白名单测试目录（需配合 `--clean-root`） |
| `--clean-root` | 空（必填） | 允许自动删除的 115 顶层目录白名单（可重复；启用 `--auto-clean-below` 时必填，绝不隐式取 `--dst-path`） |
| `--clean-every` | `500` | 每处理多少个文件检查一次 115 剩余空间 |
| `--recycle-pass-file` | 空 | 回收站单密码文件路径（也可用环境变量 `GD115_RECYCLE_PASS` 提供单个密码，错即停不试探） |
| `-v` | 关 | 成功的文件也逐条打印 |

`scan` 参数：`--include`、`--exclude`、`--min-size`、`--fast-list`。`report` 参数：`--out`（CSV 输出目录）。
`html` 参数：`--in`（必填）、`--out`、`--db`（可重复）、`--state-dir`、`--dst-cid`、`--update-tags`、`--extra-115-sha1`（可重复）、`--no-rapid-btn`。
`batch` 参数：子命令 `mkdirs` / `move` / `rename` / `delete` / `plan` / `relogin`，共用 `--cookie`、`--auth-cookie`、`--relogin-app`、`--rate`、`--cd2-db`（默认关闭，仅指定时才在 115 成功后自动按 `api_user` 回写同步 CloudDrive2 `dir_cache.sqlite`）、`--cd2-user`、`--json`（`move`/`rename`/`delete`/`plan` 默认 dry-run，加 `--apply` 才真正写入 115）。

## 限速与风控

- 所有 115 请求（第一次提交、二次校验提交、重试）都计入 `--rate`，多线程共享同一个限额，任意 1 秒内不会超过设定值。
- 遇到"频繁 / 稍后再试"一类的风控提示，全局暂停 60 秒后继续；连续出错达到 `--max-consec-errors` 就停止。
- 速度主要受 Google 范围读取影响（每个大文件一次，通常 1–5 秒）。适当增加 `--workers` 可以提速，但 115 的调用上限不变。

## 常见问题

**扫描或读取很慢，rclone 日志里有 `403 rateLimitExceeded`**
使用的是 rclone 公共 client_id，按第 1 步换成自己的。

**`status=0 code=413 网络异常`**
偶发，多见于并发较高时。用 `--retry-errors` 重跑通常就能成功，也可以降低 `--workers`。

**提示 cookie 无效或登录失效**
重新执行 `login115.py`。如果你在别处用同一个登录端登录过，这里的 cookie 会被挤掉，请换一个 `--app`。

**同一个文件跑两次会不会在 115 生成重复文件？**
状态库会跳过已成功的文件。但如果删掉状态库，或换一个 `--db` 重跑，115 可能生成同名文件。

**`no_hash` 的文件怎么办？**
这些是 Google 原生文档或快捷方式，没有固定的二进制内容，无法秒传，需要导出后另行上传。

**状态库在哪？**
默认在 `~/.local/state/gdrive-115-rapid/<源ID>.db`，可以用 `sqlite3` 直接查询。

## 开发

```bash
.venv/bin/python -m unittest discover -s tests -v
```

单元测试只 mock 115 客户端和 Google 读取，测试的是真实的秒传流程、快照合并与限速逻辑。

## 免责声明

- 本工具使用的 115 接口为非官方接口，可能随时变化；频繁调用可能导致账号受限，请自行控制频率，风险自负。
- 请只转存你有权处理的内容，并遵守 Google Drive 与 115 的服务条款。
- cookie 等同于账号登录凭证，请勿泄露或提交到代码仓库。

## 致谢

- [p115client](https://github.com/ChenyangGao/p115client)：115 接口封装
- [rclone](https://rclone.org/)：Google Drive 访问

## License

[MIT](LICENSE)
