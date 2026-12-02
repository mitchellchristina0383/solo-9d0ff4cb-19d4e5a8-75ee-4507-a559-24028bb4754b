# IPv4 地址池退池演练

用 Flask + SQLite 模拟机房从 DHCP 池中腾出一段 IPv4 地址交给静态设备：
一个地址池、一个退池区间、一个可推进的演练时钟。

## 启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

数据存放在 Docker 卷 `drill-data`（`/data/drill.db`），`docker compose down -v`
可连数据一起清掉。本地没有 Docker 时：

```bash
pip install -r requirements.txt
DRILL_DB=./data/drill.db python app.py     # http://localhost:8000
```

### 快进与后台清理

“推进演练时钟”（页面上的**快进**按钮）只在一个短事务里提交新时钟和事件，
**不在 HTTP 请求里删除过期邀约**，所以一口气拨过几万条邀约的到期点也能
毫秒级返回。时钟提交后，申请、改池、交接和租约表都按
`expires_at <= 演练时钟` 把过期邀约视为已删除；物理删除由进程内的
`OfferCleaner` 守护线程按批完成（默认每批 500 条，每批一个
`BEGIN IMMEDIATE` 短事务，积压连续时连续删批，空闲时由快进唤醒或 0.2s
轮询）。页面“当前状态”里的“过期邀约后台清理”实时显示**还有多少条待清理**，
并每秒轮询 `GET /cleanup/status`（返回 `pending / deleted_total / batches /
alive / last_error`）。清理参数可用环境变量 `CLEANUP_BATCH`、
`CLEANUP_INTERVAL` 调整（compose 已显式设置默认值；自测时调小批次可拉长
清理窗口）。清理线程启动即先 drain 一轮，因此**连续快进、或清理途中重启
服务（含 `kill -9`）后，同一 SQLite 卷里的积压都会自动清完**；到期的正式
租约（`active`）永远不会被清理，照旧在租约表显示“已到期”，而过期邀约在
快进生效的当次页面就从租约表隐藏。

## 页面与操作

| 区域 | 作用 |
| --- | --- |
| 当前状态 | 地址池、演练时钟、退池区间与交接时刻；交接检查横幅；**过期邀约待清理条数与后台进度** |
| 1 | 设置地址池（起始地址 / 大小 / 租期秒数），快进演练时钟（只提交时钟，过期邀约交后台分批清理） |
| 2 | 登记退池区间与交接时刻；为静态设备预留地址 |
| 3 | 模拟终端：申请（Offer）、确认、续租、释放；也可按终端名自动操作 |
| 4 | 区间内占用（阻塞交接的租约 / 邀约，过期邀约不再列出）与区间内预留 |
| 租约表 | 所有地址的租约状态（有效 / 邀约 / 已到期 / 退池后持有）；**过期邀约立即隐藏，到期正式租约保留为“已到期”** |
| 事件记录 | 时间线，所有规则判定都会留痕 |

## 规则实现

模型在 `store.py`，Web 层在 `app.py`，模板 `templates/index.html`。

* **登记退池**（`plan_retire`）：校验区间在池内、交接时刻晚于演练时钟；
  若区间内存在 `state='active'` 且 `expires_at > 交接时刻` 的租约，列出这些
  地址与到期时间并抛 `RuleError`，**整个事务回滚**，租约与预留在库中不变。
  登记成功后，退池立即生效（`retire_state='effective'`）。
* **退池生效后**：
  * 区间内 `reserve` 被拒（不再预留）；
  * 区间内 `apply` 被拒（不再分配新地址）；
  * 区间内 `confirm` 一律返回 `confirm_retired`，包括此前的预留
    （旧预留不可确认，网页标记“已失效”）；
  * 既有租约保留，`renew` 允许但 `expires_at` 被压到交接时刻
    （`renew_capped`）；租约本身到期时间不会被缩短；
  * 区间外（池内但在退池区间外）的申请 / 确认 / 续租 / 释放完全照常。
* **交接**（`execute_handover`）：要求演练时钟 ≥ 交接时刻，且区间内没有
  未到期租约 / 邀约（`occupied_in_retire_range`），否则列出阻塞地址并拒绝。
  网页上的“完成交接”按钮只在 `handover_status()` 判定可交接时启用。
* **并发**：每个写操作都在 `BEGIN IMMEDIATE` 事务内完成读-判-写，SQLite
  串行化写者。确认 / 续租 / 释放与登记退池、完成交接交错时，后提交的一方
  看到的是先提交者已落库的状态，因此不会出现“同时既交接成功又产生区间内新
  租约”的结果；`tests/test_rules.py` 里用双线程 + Barrier 反复压测了这几组
  交错。后台清理每批也是一个 `BEGIN IMMEDIATE` 短事务，先在事务内按主键
  选出本批 ip 再按主键删除，与申请的 `INSERT OR REPLACE` 串行：同一地址
  的过期邀约若已被新邀约 / 租约替换，清理器要么删旧行（新申请拿不到写锁）、
  要么看到未到期的新行（不会选中），绝不会误删新记录。

### 时间与租约模型

* 所有时间以整数秒存储；演练时钟 `config.clock`，只能向前推进。
* 申请产生 offer，占位 `min(租期, 300)` 秒；快进只移动时钟，**过期 offer
  立即在所有判定与租约表展示中视为已删除**，物理行由 `OfferCleaner` 分批
  删除（`tests/test_cleanup.py` 与 `tests/cleanup_e2e.py` 覆盖）。
* 确认把 offer 转成有效租约，到期时刻 = 当前时钟 + 租期。
* 续租把到期时刻推到 当前时钟 + 租期（退池区间内不超过交接时刻）。
* 释放删除租约；已到期的租约也视为不再占用，可直接交接。
* **改池的占用检查只把“未过期的邀约”和所有正式租约算作记录**：快进后只剩
  过期邀约积压时改池立即成功（物理清理可能还在后台跑）；到期的正式租约仍
  保留并继续阻塞改池，需要重来走“清空并重置”。

## 测试

```bash
python -m unittest discover -s tests -v     # 30 个用例（test_rules 23 + test_cleanup 7）
python tests/http_demo.py http://127.0.0.1:8000   # 对运行中的服务走一遍页面流程
```

新增的异步清理自测（`tests/test_cleanup.py`，纯 stdlib，不依赖 Flask）：

* 快进只提交时钟、不删行；过期邀约在 `leases()` / `handover_status()` 中
  立即视为已删除；分批 drain 后物理行消失；
* 到期的正式租约仍显示“已到期”且仍阻塞改池；只有过期邀约积压时改池成功
  （含把池缩小到积压区间之外的情形）；
* 4000 条积压、每批 100 的清理线程运行中，在 25 个分散地址上复用申请 +
  确认，最终这些正式租约全部完好、其余积压清零、`deleted_total>0`；
* 连续两次大跳快进后积压清完；
* 清理途中停掉 Cleaner 与连接模拟“服务被杀”，用同一 DB 新建 Store +
  Cleaner 模拟重启，积压自动续清，未到期 / 已到期两条正式租约都保留。

两个对真实 HTTP 服务的端到端脚本（服务端需 Flask，客户端只用标准库）：

```bash
# 主场景：脚本自己向 --db 播种数万条积压，再走网页快进 / 改池 / 复用 / 重置
PYTHONPATH=<Flask wheels 目录> python tests/cleanup_e2e.py \
    --base http://127.0.0.1:8011 --db /tmp/cleanup-e2e/main.db --count 40000
# 重启恢复：脚本自行拉起 app.py、网页快进、清理途中 kill -9、同库重启并核对
PYTHONPATH=<Flask wheels 目录> python tests/restart_recovery.py
```

> 想稳定观察到“动作落在清理窗口内”，把服务用 `CLEANUP_BATCH=10` 启动并把
> `--count` 调到 40000；本机磁盘极快时默认批次（500）下数万行可能在
> 1 秒内清完，竞争由 `test_cleanup.py` 的线程用例确定性覆盖。

## 实测结果

本机无 Docker 守护进程、系统 Python 也没有 pip / Flask；以下结果是从
PyPI 下载与 `requirements.txt` 同版本的 Flask 3.1.3 及其依赖 wheel，解压到
`/tmp/flaskdeps/pylibs` 后，用与镜像相同的入口 `python app.py`
（Python 3.11；镜像为 3.12-slim，代码只用 stdlib + Flask）跑出来的。

* **单元测试 30/30 通过**（`python -m unittest discover -s tests`，约 3s）：
  原 23 个退池规则 / 并发用例全部保持通过，新增 7 个异步清理用例全部通过。
* **原页面流程回归**：`tests/http_demo.py` 对最终代码的 8000 端口服务跑通：
  拒绝退池并列出 192.0.2.5、快进后登记成功、旧预留确认被拒
  （`confirm_retired`）、区间外申请 / 确认 / 续租成功、未到交接时刻被拒、
  到点交接成功、页面显示“已交接”，并发续租 + 快进也正常。
* **`tests/cleanup_e2e.py` 29/29 检查通过**（最终代码，`CLEANUP_BATCH=10`、
  40000 条积压、库 `/tmp/cleanup-final3/main.db`）：
  * 两次快进的 302 响应分别为 **0.004s / 0.005s**（旧实现要在请求事务里
    删完整批）；
  * `/cleanup/status` 的 pending 轨迹 `40000 → 38150 → 26880 → … → 7550 → 0`
    （16 次采样），进程累计 `deleted_total=40000 / batches=4000`，无报错；
  * **改池动作发生时 pending=40000**（快进后第一次状态查询尚未删批），
    `POST /pool` 缩小到 254 成功并 flash“地址池已更新”；
  * **复用动作发生时 pending=38150**：`192.0.2.5` 申请 + 确认成功，
    `192.0.2.6` 的新邀约（不确认）保留；清完后直接查库：`.5` 为
    `reuse-e2e` 的 `active` 租约（到期 = 快进时钟 + 600），`.6` 为
    `fresh-offer` 的 `offered` 行且 `expires_at > clock`，全表只剩这 2 行；
  * 页面含 `reuse-e2e` 有效租约、服务端渲染计数 0、轮询脚本通过
    `node --check`；`/reset` 后 `192.0.2.5` 重新申请 / 确认成功，页面显示
    `after-reset` 有效租约。
  * 更早一轮（`CLEANUP_BATCH=50`、30000 条）同样 28/28 通过，改池 / 复用
    时 pending 分别为 22550 / 22550。
* **`tests/restart_recovery.py` 13/13 检查通过**（12000 条邀约 + 两条正式
  租约，`CLEANUP_BATCH=50`）：网页快进后观察到清理进行到
  `pending=4250`（首进程已删 7800 条 / 156 批）时 `kill -9` 服务；用同一
  DB 重启后新 Cleaner 启动即续清，首轮状态即为 `batches=83 /
  deleted_total=4150 / pending=0`；库内邀约行归零，未到期正式租约
  `keep-active`（到期 `clock+3600`）与已到期正式租约 `keep-expired`
  （到期 `clock+10`）都原样保留，页面分别显示“有效”和“已到期”。
* `docker-compose.yml` 已用 PyYAML 解析校验（服务 `drill`、卷
  `drill-data`、healthcheck 与环境变量结构正确）；模板内联轮询 JS 用
  Node 22 `node --check` 通过。

## 未完成项 / 已知限制

* 本沙箱**没有 Docker CLI / 守护进程，也没有 root**，因此
  `docker compose up --build` 仍未能在本机实际执行；compose / Dockerfile
  沿用原有可启动结构并增补了 healthcheck 与 `CLEANUP_BATCH/INTERVAL`
  环境变量，应用已用与容器相同的 `python app.py` 入口、相同的
  `Flask==3.1.3` 在 Python 3.11 下完整实测。建议在有 Docker 的机器上执行
  `docker compose up --build` 后打开 http://localhost:8000 复核一次
  （`docker compose ps` 应看到 healthcheck 健康）。
* 系统 Python 无 pip / ensurepip；实测用的 Flask 依赖是下载 wheel 解压到
  `/tmp/flaskdeps/pylibs` 并以 `PYTHONPATH` 引入的（不在仓库内，不影响
  镜像构建——镜像内 `pip install -r requirements.txt` 所需 wheel 均已确认
  可从 PyPI 获取）。
* 后台清理线程随 Web 进程存活（守护线程）；当前 compose 单容器、
  `python app.py` 单进程 + `threaded=True`。若将来改用多 worker / 多副本，
  多个 Cleaner 并发删批仍是安全的（每批 `BEGIN IMMEDIATE` + 主键删除串行），
  但进度计数是各进程本地统计，页面 `deleted_total` 只反映当前进程。
* 只支持一个地址池、一个退池区间（按要求）；退池登记后不能取消，
  需要重来只能“清空并重置”（重置也会清空积压，且与后台清理的写事务串行）。
* 演练时钟与真实时间无关；正式租约（`active`）到期后不物理删除、只在查询时
  按 `expires_at` 显示“已到期”（本次按要求保持这一行为）；只有过期邀约由
  后台分批物理清理。
* 未做鉴权、CSRF 与多用户隔离；SQLite 单写者，适合演示而非生产负载。
