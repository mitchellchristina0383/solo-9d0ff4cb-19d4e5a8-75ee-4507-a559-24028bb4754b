"""IPv4 退池演练的领域模型与持久化（SQLite）。

时间以整数秒（Unix 时间戳）存储。每个写操作都在 ``BEGIN IMMEDIATE`` 事务中
执行，SQLite 串行化写者，因此“确认 / 续租 / 释放”与“登记退池 / 完成交接”
并发时，总有一方先提交，另一方依据其已提交的状态判定规则，不会两边同时越线。

退池语义（只支持一个池、一个退池区间）：

* 登记退池时，若区间内存在**到期时刻晚于交接时刻**的有效租约，则列出这些地址
  并拒绝登记；此时租约与预留都不改动。
* 登记成功后，退池即生效：
    - 区间内不再登记预留，也不再接受新申请 / 确认（旧预留同样不能确认）；
    - 已有租约继续有效，但续租最多只能延到交接时刻；
    - 区间外照常办理。
* 区间内仍有未到期的租约或邀约时，网页列出这些占用地址并拒绝交接；
  全部释放或到期后（时钟推进到其到期之后）才显示可交接。

### 快进与过期邀约的后台清理

* ``tick`` 只在一个短事务里提交新时钟与事件，**不在请求内删除过期邀约**，
  因此一口气拨过大量邀约到期点时网页也能立即返回。
* 时钟提交后，所有规则判定（申请 / 预留 / 改池 / 交接 / 页面展示）都按
  ``expires_at <= clock`` 把过期邀约视为已删除，与它是否已被物理清理无关。
* 过期邀约行由 ``OfferCleaner`` 守护线程按批（默认每批 500 条，每批一个
  ``BEGIN IMMEDIATE`` 短事务）删除；积压连续时不停顿地连续删批，空闲时由
  ``tick`` 唤醒或按间隔轮询。
* 清理依据就是 ``leases`` 表本身：服务重启后 Cleaner 启动即先 drain 一轮，
  所以“清理中重启 / 连续快进”后积压仍会自动清完；沿用同一 SQLite 文件与卷。
* 到期的正式租约（``state='active'``）不参与清理，照旧保留并在租约表显示
  “已到期”；租约表对过期邀约则立即隐藏。
"""
import re
import sqlite3
import threading
import time
from contextlib import contextmanager

DEFAULT_POOL_START = 0xC0000201  # 192.0.2.1
DEFAULT_POOL_SIZE = 254          # 192.0.2.1 - 192.0.2.254
DEFAULT_LEASE_SECONDS = 3600
OFFER_SECONDS = 300
MAX_POOL_SIZE = 65534

# 过期邀约后台分批清理：每批删除条数与空闲轮询间隔（秒）
OFFER_CLEANUP_BATCH = 500
OFFER_CLEANUP_IDLE = 0.2

RETIRE_NONE = "none"
RETIRE_EFFECTIVE = "effective"

# 动作结果类型，供网页按类型着色
T_CONFIRM_RETIRED = "confirm_retired"
T_CONFIRM_OK = "confirm_ok"
T_RENEW_OK = "renew_ok"
T_RENEW_CAPPED = "renew_capped"
T_OFFER_OK = "offer_ok"
T_RELEASE_OK = "release_ok"

DEFAULT_CONFIG = {
    "pool_start": str(DEFAULT_POOL_START),
    "pool_size": str(DEFAULT_POOL_SIZE),
    "lease_seconds": str(DEFAULT_LEASE_SECONDS),
    "retire_start": "",
    "retire_end": "",
    "retire_handover": "",
    "retire_state": RETIRE_NONE,
    "handover_done": "0",
}

SCHEMA = """
CREATE TABLE IF NOT EXISTS config (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS leases (
    ip INTEGER PRIMARY KEY,
    state TEXT NOT NULL,          -- offered | active
    expires_at INTEGER NOT NULL,
    lease_until INTEGER NOT NULL,
    client TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS reservations (
    ip INTEGER PRIMARY KEY,
    client TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at INTEGER NOT NULL,
    kind TEXT NOT NULL,
    ip INTEGER,
    detail TEXT NOT NULL DEFAULT ''
);
"""


class RuleError(Exception):
    """违反演练规则；消息直接展示给网页。"""

    def __init__(self, message, blockers=None):
        super().__init__(message)
        self.blockers = blockers or []


def fmt_ipv4(n):
    n = int(n) & 0xFFFFFFFF
    return ".".join(str((n >> s) & 0xFF) for s in (24, 16, 8, 0))


def ipv4_prefix(text):
    text = (text or "").strip()
    if "/" in text:
        text = text.split("/", 1)[0]
    parts = text.split(".")
    if len(parts) != 4:
        raise RuleError("IPv4 地址格式不当：%r" % text)
    n = 0
    for part in parts:
        if not part.isdigit() or (len(part) > 1 and part[0] == "0"):
            raise RuleError("IPv4 地址格式不当：%r" % text)
        v = int(part)
        if not 0 <= v <= 255:
            raise RuleError("IPv4 地址超出范围：%r" % text)
        n = (n << 8) | v
    return n


def parse_int(raw, name):
    raw = str(raw or "").strip()
    if not raw:
        raise RuleError("缺少%s" % name)
    try:
        return int(raw)
    except ValueError:
        raise RuleError("%s 必须是整数：%r" % (name, raw))


def normalize_datetime(raw):
    raw = (raw or "").strip().replace(" ", "T")
    if not raw:
        return ""
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2})?", raw):
        raise RuleError("时间格式应为 YYYY-MM-DDTHH:MM")
    return raw


def to_epoch(raw, name):
    raw = normalize_datetime(raw)
    if not raw:
        raise RuleError("缺少%s" % name)
    if len(raw) == 16:
        raw += ":00"
    return int(time.mktime(time.strptime(raw, "%Y-%m-%dT%H:%M:%S")))


def from_epoch(value):
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(int(value)))


class Store:
    def __init__(self, path, default_clock=None):
        self.path = path
        self._local = threading.local()
        self._seed_clock = int(time.time() if default_clock is None else default_clock)
        conn = self._conn()
        conn.executescript(SCHEMA)
        if conn.execute("SELECT value FROM config WHERE key='clock'").fetchone() is None:
            for key, value in DEFAULT_CONFIG.items():
                conn.execute(
                    "INSERT OR IGNORE INTO config(key, value) VALUES(?,?)", (key, value))
            conn.execute(
                "INSERT OR REPLACE INTO config(key, value) VALUES('clock', ?)",
                (str(self._seed_clock),))

    # ------------------------------------------------------------------ 连接
    def _conn(self):
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(self.path, timeout=30, isolation_level=None,
                                   check_same_thread=False)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA busy_timeout=30000")
            self._local.conn = conn
        return conn

    @property
    def conn(self):
        return self._conn()

    @contextmanager
    def tx(self):
        """写事务：BEGIN IMMEDIATE 让退池与租约操作严格串行。"""
        conn = self._conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise

    # ------------------------------------------------------------------ 配置
    def cfg(self, key):
        row = self._conn().execute(
            "SELECT value FROM config WHERE key=?", (key,)).fetchone()
        return row["value"] if row else DEFAULT_CONFIG.get(key, "")

    def _set(self, conn, key, value):
        conn.execute("INSERT OR REPLACE INTO config(key, value) VALUES(?,?)",
                     (key, str(value)))

    def _event(self, conn, at, kind, ip=None, detail=""):
        conn.execute(
            "INSERT INTO events(at, kind, ip, detail) VALUES(?,?,?,?)",
            (int(at), kind, ip, detail))

    @property
    def clock(self):
        return int(self.cfg("clock"))

    def pool(self):
        start = int(self.cfg("pool_start"))
        size = int(self.cfg("pool_size"))
        return start, start + size - 1

    def retire_range(self):
        if self.cfg("retire_state") == RETIRE_NONE:
            return None
        return int(self.cfg("retire_start")), int(self.cfg("retire_end"))

    def in_pool(self, ip):
        start, end = self.pool()
        return start <= ip <= end

    def in_retire_range(self, ip):
        rr = self.retire_range()
        return rr is not None and rr[0] <= ip <= rr[1]

    def state(self):
        start, end = self.pool()
        st = self.cfg("retire_state")
        retire = None
        if st != RETIRE_NONE:
            retire = {
                "start": int(self.cfg("retire_start")),
                "end": int(self.cfg("retire_end")),
                "handover": int(self.cfg("retire_handover")),
                "start_text": fmt_ipv4(int(self.cfg("retire_start"))),
                "end_text": fmt_ipv4(int(self.cfg("retire_end"))),
                "handover_text": from_epoch(int(self.cfg("retire_handover"))),
                "handover_done": self.cfg("handover_done") == "1",
            }
        return {
            "clock": self.clock,
            "clock_text": from_epoch(self.clock),
            "pool_start": start,
            "pool_end": end,
            "pool_start_text": fmt_ipv4(start),
            "pool_end_text": fmt_ipv4(end),
            "pool_size": end - start + 1,
            "lease_seconds": int(self.cfg("lease_seconds")),
            "retire": retire,
            "retire_state": st,
            "handover_done": self.cfg("handover_done") == "1",
        }

    # ------------------------------------------------------------------ 查询
    def reservations(self):
        rows = self._conn().execute(
            "SELECT * FROM reservations ORDER BY ip").fetchall()
        effective = self.cfg("retire_state") == RETIRE_EFFECTIVE
        return [{
            "ip": r["ip"], "ip_text": fmt_ipv4(r["ip"]), "client": r["client"],
            "created_text": from_epoch(r["created_at"]),
            "in_retire_range": self.in_retire_range(r["ip"]),
            "confirmable": not (effective and self.in_retire_range(r["ip"])),
        } for r in rows]

    def leases(self):
        """页面展示：所有租约行及其对外状态。"""
        now = self.clock
        effective = self.cfg("retire_state") == RETIRE_EFFECTIVE
        rows = []
        for r in self._conn().execute("SELECT * FROM leases ORDER BY ip").fetchall():
            # 过期邀约在快进生效后即视为已删除：租约表立即隐藏，
            # 物理行由后台分批清理；到期的正式租约照旧保留并显示“已到期”。
            if r["state"] == "offered" and r["expires_at"] <= now:
                continue
            if r["expires_at"] <= now:
                display = "expired"
            elif r["state"] == "offered":
                display = "offered"
            elif effective and self.in_retire_range(r["ip"]):
                display = "retired"
            else:
                display = "active"
            rows.append({
                "ip": r["ip"], "ip_text": fmt_ipv4(r["ip"]),
                "state": display, "client": r["client"],
                "expires_text": from_epoch(r["expires_at"]),
                "lease_until_text": from_epoch(r["lease_until"]),
                "in_retire_range": self.in_retire_range(r["ip"]),
                "note": r["note"],
            })
        return rows

    def occupied_in_retire_range(self):
        """仍占用退池段、会阻塞交接的租约（含未到期邀约）。"""
        rr = self.retire_range()
        if rr is None:
            return []
        now = self.clock
        rows = self._conn().execute(
            "SELECT * FROM leases WHERE ip BETWEEN ? AND ? "
            "AND state IN ('offered','active') AND expires_at>? ORDER BY ip",
            (rr[0], rr[1], now)).fetchall()
        return [{
            "ip": r["ip"], "ip_text": fmt_ipv4(r["ip"]),
            "type": "offer" if r["state"] == "offered" else "lease",
            "client": r["client"],
            "expires_text": from_epoch(r["expires_at"]),
        } for r in rows]

    def events(self, limit=100):
        rows = self._conn().execute(
            "SELECT * FROM events ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [{
            "at_text": from_epoch(r["at"]), "kind": r["kind"],
            "ip_text": fmt_ipv4(r["ip"]) if r["ip"] is not None else "—",
            "detail": r["detail"],
        } for r in rows]

    def handover_status(self):
        """返回 (是否可交接, 说明, 阻塞列表)。"""
        st = self.state()
        if st["retire_state"] == RETIRE_NONE:
            return False, "尚未设置退池计划", []
        if st["retire"]["handover_done"]:
            return False, "已完成交接，退池区间已交给静态设备", []
        blockers = self.occupied_in_retire_range()
        handover = st["retire"]["handover"]
        if blockers:
            return False, ("区间内仍有 %d 个地址占用，须全部释放或到期后才能交接"
                           % len(blockers)), blockers
        if st["clock"] < handover:
            return False, ("区间内已无占用；演练时钟到达交接时刻 %s 后即可交接"
                           % from_epoch(handover)), []
        return True, "区间内已无占用且已到交接时刻，可以交接", []

    # ------------------------------------------------------------------ 配置操作
    def configure_pool(self, start_raw, size_raw, lease_seconds_raw):
        start = ipv4_prefix(start_raw)
        size = parse_int(size_raw, "池大小")
        lease_seconds = parse_int(lease_seconds_raw, "租期秒数")
        if start + size - 1 > 0xFFFFFFFF:
            raise RuleError("地址池越过 IPv4 上界")
        if not 1 <= size <= MAX_POOL_SIZE:
            raise RuleError("池大小须在 1..%d" % MAX_POOL_SIZE)
        if lease_seconds <= 0:
            raise RuleError("租期秒数必须为正")
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            # 过期邀约快进后即视为已删除（后台分批物理清理），不阻塞改池；
            # 到期的正式租约仍保留在表中，照旧阻止改池，需要重来请重置演练。
            blocking = conn.execute(
                "SELECT COUNT(*) FROM leases WHERE NOT "
                "(state='offered' AND expires_at<=?)", (now,)).fetchone()[0]
            if blocking:
                raise RuleError(
                    "仍有有效租约 / 未过期邀约 / 保留的到期正式租约记录，"
                    "不能再改地址池（过期邀约会在快进后由后台自动清理）；"
                    "可先重置演练")
            if self.cfg("retire_state") != RETIRE_NONE:
                raise RuleError("已有退池计划，不能再改地址池")
            self._set(conn, "pool_start", start)
            self._set(conn, "pool_size", size)
            self._set(conn, "lease_seconds", lease_seconds)
            self._event(conn, self.clock, "configure", None,
                        "地址池 %s - %s，共 %d 个，租期 %d 秒"
                        % (fmt_ipv4(start), fmt_ipv4(start + size - 1),
                           size, lease_seconds))

    def reserve(self, ip_raw, client):
        ip = ipv4_prefix(ip_raw)
        client = (client or "").strip() or "静态设备"
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            if not self.in_pool(ip):
                raise RuleError("%s 不在地址池内" % fmt_ipv4(ip))
            if self.cfg("retire_state") == RETIRE_EFFECTIVE and self.in_retire_range(ip):
                raise RuleError("退池已生效：区间内 %s 不再预留地址" % fmt_ipv4(ip))
            active = conn.execute(
                "SELECT 1 FROM leases WHERE ip=? AND state IN ('offered','active') "
                "AND expires_at>?", (ip, now)).fetchone()
            if active:
                raise RuleError("%s 正被占用，无法预留" % fmt_ipv4(ip))
            cur = conn.execute(
                "INSERT OR IGNORE INTO reservations(ip, client, created_at) "
                "VALUES(?,?,?)", (ip, client, now))
            if not cur.rowcount:
                raise RuleError("%s 已有预留" % fmt_ipv4(ip))
            self._event(conn, now, "reserve", ip, "为 %s 预留" % client)

    def unreserve(self, ip_raw):
        ip = ipv4_prefix(ip_raw)
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            cur = conn.execute("DELETE FROM reservations WHERE ip=?", (ip,))
            if not cur.rowcount:
                raise RuleError("%s 没有预留" % fmt_ipv4(ip))
            self._event(conn, now, "unreserve", ip, "取消预留")

    # ------------------------------------------------------------------ 退池
    def plan_retire(self, start_raw, end_raw, handover_raw):
        """登记退池；成功后立即生效。"""
        start = ipv4_prefix(start_raw)
        end = ipv4_prefix(end_raw)
        handover = to_epoch(handover_raw, "交接时刻")
        if start > end:
            raise RuleError("退池区间起点晚于终点")
        pool_start, pool_end = self.pool()
        if start < pool_start or end > pool_end:
            raise RuleError("退池区间必须位于地址池 %s - %s 内"
                            % (fmt_ipv4(pool_start), fmt_ipv4(pool_end)))
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            if self.cfg("retire_state") != RETIRE_NONE:
                raise RuleError("已存在退池计划，请先重置演练")
            if handover <= now:
                raise RuleError("交接时刻必须晚于当前演练时钟 %s" % from_epoch(now))
            rows = conn.execute(
                "SELECT * FROM leases WHERE ip BETWEEN ? AND ? AND state='active' "
                "AND expires_at>? ORDER BY ip", (start, end, handover)).fetchall()
            blockers = [{
                "ip": r["ip"], "ip_text": fmt_ipv4(r["ip"]), "client": r["client"],
                "expires_text": from_epoch(r["expires_at"]),
            } for r in rows]
            if blockers:
                lines = ["拒绝退池：以下 %d 个地址的租约晚于交接时刻 %s 才到期。"
                         "未做任何改动，租约与预留保持不变："
                         % (len(blockers), from_epoch(handover))]
                for b in blockers:
                    lines.append("  %s（%s，到期 %s）"
                                 % (b["ip_text"], b["client"], b["expires_text"]))
                raise RuleError("\n".join(lines), blockers)
            self._set(conn, "retire_start", start)
            self._set(conn, "retire_end", end)
            self._set(conn, "retire_handover", handover)
            self._set(conn, "retire_state", RETIRE_EFFECTIVE)
            self._set(conn, "handover_done", "0")
            self._event(conn, now, "retire-effective", None,
                        "退池生效：%s - %s 停止分配，交接时刻 %s"
                        % (fmt_ipv4(start), fmt_ipv4(end), from_epoch(handover)))
        return {"start": start, "end": end, "handover": handover}

    def execute_handover(self):
        """区间内无占用时完成交接。"""
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            if self.cfg("retire_state") == RETIRE_NONE:
                raise RuleError("尚未设置退池区间")
            if self.cfg("handover_done") == "1":
                raise RuleError("已经完成交接")
            handover = int(self.cfg("retire_handover"))
            if now < handover:
                raise RuleError("演练时钟尚未到达交接时刻 %s"
                                % from_epoch(handover))
            start = int(self.cfg("retire_start"))
            end = int(self.cfg("retire_end"))
            rows = conn.execute(
                "SELECT * FROM leases WHERE ip BETWEEN ? AND ? "
                "AND state IN ('offered','active') AND expires_at>? ORDER BY ip",
                (start, end, now)).fetchall()
            if rows:
                lines = ["拒绝交接：区间内仍有 %d 个地址占用，须全部释放或到期："
                         % len(rows)]
                for r in rows:
                    lines.append("  %s（%s，到期 %s）"
                                 % (fmt_ipv4(r["ip"]), r["client"],
                                    from_epoch(r["expires_at"])))
                raise RuleError("\n".join(lines))
            self._set(conn, "handover_done", "1")
            self._event(conn, now, "handover", None,
                        "交接完成：%s - %s 已交给静态设备"
                        % (fmt_ipv4(start), fmt_ipv4(end)))
        return {"start": start, "end": end}

    # ------------------------------------------------------------------ 时钟 / 清理
    def tick(self, seconds):
        """推进演练时钟并立即提交；不在此删除过期邀约。

        快进只改时钟（加一条事件），所以即使一次越过大量邀约到期点，
        请求也能很快返回。过期邀约按 ``expires_at<=clock`` 在所有判定中
        视为已删除，物理清理交给 :class:`OfferCleaner` 后台分批完成。
        """
        seconds = parse_int(seconds, "推进秒数")
        if seconds < 0:
            raise RuleError("演练时钟只能向前推进")
        with self.tx() as conn:
            now = int(self.cfg("clock")) + seconds
            self._set(conn, "clock", now)
            self._event(conn, now, "tick", None, "演练时钟推进 %d 秒" % seconds)
        return now

    def pending_offer_count(self):
        """待物理清理的过期邀约条数（按当前时钟判定，与清理进度无关）。"""
        now = self.clock
        return int(self._conn().execute(
            "SELECT COUNT(*) FROM leases "
            "WHERE state='offered' AND expires_at<=?", (now,)).fetchone()[0])

    def cleanup_expired_offers(self, batch_size=OFFER_CLEANUP_BATCH):
        """删除一批过期邀约，返回本批删除条数（0 表示无积压）。

        整批在一个 ``BEGIN IMMEDIATE`` 短事务内完成：先在事务中按主键
        选出本批 ip，再按主键删除。写事务串行化保证：若某地址的过期邀约
        刚被 ``apply`` 的 ``INSERT OR REPLACE`` 换成新邀约，清理事务要么
        看到旧行（删除旧行，且新申请无法插入）、要么看到新行（未到期，
        不会被选中），绝不会删掉同一地址的新邀约 / 正式租约。
        """
        batch_size = max(1, int(batch_size))
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            rows = conn.execute(
                "SELECT ip FROM leases WHERE state='offered' "
                "AND expires_at<=? ORDER BY ip LIMIT ?",
                (now, batch_size)).fetchall()
            if not rows:
                return 0
            conn.executemany("DELETE FROM leases WHERE ip=?",
                             [(r["ip"],) for r in rows])
            return len(rows)

    def drain_expired_offers(self, batch_size=OFFER_CLEANUP_BATCH,
                             max_batches=100000):
        """同步清完所有过期邀约（测试 / 脚本 / 启动恢复用）。"""
        total = 0
        batches = 0
        while batches < max_batches:
            deleted = self.cleanup_expired_offers(batch_size)
            total += deleted
            batches += 1
            if deleted < batch_size:
                break
        return {"deleted": total, "batches": batches}

    # ------------------------------------------------------------------ 终端
    def _pick_free(self, conn, now):
        start, end = self.pool()
        for ip in range(start, end + 1):
            if self.in_retire_range(ip):
                continue
            if conn.execute(
                    "SELECT 1 FROM leases WHERE ip=? AND expires_at>?",
                    (ip, now)).fetchone():
                continue
            if conn.execute("SELECT 1 FROM reservations WHERE ip=?",
                            (ip,)).fetchone():
                continue
            return ip
        return None

    def apply(self, client, ip_raw=""):
        """终端申请（DHCPDISCOVER 类比），产生短期邀约。"""
        client = (client or "").strip() or "终端"
        requested = ipv4_prefix(ip_raw) if (ip_raw or "").strip() else None
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            start, end = self.pool()
            ip = requested
            if ip is None:
                ip = self._pick_free(conn, now)
                if ip is None:
                    raise RuleError("池内没有可分配地址（区间已列入退池）")
            if not (start <= ip <= end):
                raise RuleError("%s 不在地址池内" % fmt_ipv4(ip))
            if self.in_retire_range(ip):
                raise RuleError("退池已生效：区间内 %s 不再接受申请" % fmt_ipv4(ip))
            if conn.execute(
                    "SELECT 1 FROM leases WHERE ip=? AND expires_at>?",
                    (ip, now)).fetchone():
                raise RuleError("%s 正被占用，无法申请" % fmt_ipv4(ip))
            res = conn.execute(
                "SELECT * FROM reservations WHERE ip=?", (ip,)).fetchone()
            if res is not None and res["client"] != client:
                raise RuleError("%s 已预留给 %s" % (fmt_ipv4(ip), res["client"]))
            # 邀约最多占用 min(租期, 300) 秒，之后自动失效
            expiry = now + min(int(self.cfg("lease_seconds")), OFFER_SECONDS)
            conn.execute(
                "INSERT OR REPLACE INTO leases(ip, state, expires_at, lease_until, "
                "client, note) VALUES(?,?,?,?,?,?)",
                (ip, "offered", expiry, expiry, client,
                 "预留设备" if res else "新申请"))
            self._event(conn, now, T_OFFER_OK, ip, "%s 申请到邀约" % client)
            return {"ok": True, "type": T_OFFER_OK, "ip": ip,
                    "message": "申请成功：%s 获得邀约，请在 %s 前确认"
                    % (fmt_ipv4(ip), from_epoch(expiry))}

    def confirm(self, client, ip_raw):
        client = (client or "").strip() or "终端"
        ip = ipv4_prefix(ip_raw)
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            return self._confirm_locked(conn, client, ip, now)

    def _confirm_locked(self, conn, client, ip, now):
        start, end = self.pool()
        if not (start <= ip <= end):
            raise RuleError("%s 不在地址池内" % fmt_ipv4(ip))
        res = conn.execute(
            "SELECT * FROM reservations WHERE ip=?", (ip,)).fetchone()
        lease = conn.execute("SELECT * FROM leases WHERE ip=?", (ip,)).fetchone()

        if self.in_retire_range(ip):
            self._event(conn, now, T_CONFIRM_RETIRED, ip,
                        "%s 尝试确认退池区间内的地址" % client)
            if res is not None:
                return {"ok": False, "type": T_CONFIRM_RETIRED, "ip": ip,
                        "message": "退池已生效：区间内不再预留地址，"
                                   "旧预留 %s 不能确认" % fmt_ipv4(ip)}
            return {"ok": False, "type": T_CONFIRM_RETIRED, "ip": ip,
                    "message": "退池已生效：%s 属于退池区间，不能再分配"
                    % fmt_ipv4(ip)}

        if lease is not None and lease["expires_at"] > now \
                and lease["state"] == "active":
            raise RuleError("%s 已有有效租约（%s），如需延长请用续租"
                            % (fmt_ipv4(ip), lease["client"]))
        if lease is not None and lease["state"] == "offered" \
                and lease["expires_at"] > now and lease["client"] != client:
            raise RuleError("%s 的邀约属于 %s，不能由 %s 确认"
                            % (fmt_ipv4(ip), lease["client"], client))
        if res is not None and res["client"] != client:
            raise RuleError("%s 已预留给 %s，不能由 %s 确认"
                            % (fmt_ipv4(ip), res["client"], client))
        from_offer = (lease is not None and lease["state"] == "offered"
                      and lease["expires_at"] > now)
        return self._grant(conn, client, ip, now, res, from_offer)

    def _grant(self, conn, client, ip, now, res, from_offer):
        expiry = now + int(self.cfg("lease_seconds"))
        conn.execute(
            "INSERT OR REPLACE INTO leases(ip, state, expires_at, lease_until, "
            "client, note) VALUES(?,?,?,?,?,?)",
            (ip, "active", expiry, expiry, client,
             "预留设备" if res else ("由邀约确认" if from_offer else "")))
        self._event(conn, now, T_CONFIRM_OK, ip, "%s 确认租约" % client)
        return {"ok": True, "type": T_CONFIRM_OK, "ip": ip,
                "message": "确认成功：%s 租约至 %s"
                % (fmt_ipv4(ip), from_epoch(expiry))}

    def renew(self, client, ip_raw):
        client = (client or "").strip() or "终端"
        ip = ipv4_prefix(ip_raw)
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            lease = conn.execute("SELECT * FROM leases WHERE ip=?", (ip,)).fetchone()
            if lease is None:
                raise RuleError("%s 没有租约" % fmt_ipv4(ip))
            if lease["client"] != client:
                raise RuleError("%s 的租约属于 %s，不能由 %s 续租"
                                % (fmt_ipv4(ip), lease["client"], client))
            if lease["expires_at"] <= now:
                raise RuleError("%s 的租约已于 %s 到期，需重新确认"
                                % (fmt_ipv4(ip), from_epoch(lease["expires_at"])))
            if lease["state"] != "active":
                raise RuleError("%s 尚未确认，请先确认邀约" % fmt_ipv4(ip))

            duration = int(self.cfg("lease_seconds"))
            new_expiry = now + duration
            capped = False
            handover = None
            if self.in_retire_range(ip):
                # 退池生效后：续租最多延到交接时刻
                handover = int(self.cfg("retire_handover"))
                if new_expiry > handover:
                    new_expiry = handover
                    capped = True
            if new_expiry <= lease["expires_at"]:
                reason = ("（最多延到交接时刻 %s）" % from_epoch(handover)
                          if handover is not None else "")
                return {"ok": True, "type": T_RENEW_OK, "ip": ip,
                        "message": "续租未延长：%s 租约仍至 %s%s"
                        % (fmt_ipv4(ip), from_epoch(lease["expires_at"]), reason)}
            conn.execute(
                "UPDATE leases SET expires_at=?, lease_until=? WHERE ip=?",
                (new_expiry, new_expiry, ip))
            self._event(conn, now, T_RENEW_CAPPED if capped else T_RENEW_OK, ip,
                        "%s 续租至 %s%s"
                        % (client, from_epoch(new_expiry),
                           "（止于交接时刻）" if capped else ""))
            return {"ok": True, "type": T_RENEW_CAPPED if capped else T_RENEW_OK,
                    "ip": ip,
                    "message": "续租成功：%s 租约至 %s%s"
                    % (fmt_ipv4(ip), from_epoch(new_expiry),
                       "（最多延到交接时刻）" if capped else "")}

    def release(self, client, ip_raw):
        client = (client or "").strip() or "终端"
        ip = ipv4_prefix(ip_raw)
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            lease = conn.execute("SELECT * FROM leases WHERE ip=?", (ip,)).fetchone()
            if lease is None:
                raise RuleError("%s 没有租约" % fmt_ipv4(ip))
            if lease["client"] != client:
                raise RuleError("%s 的租约属于 %s，不能由 %s 释放"
                                % (fmt_ipv4(ip), lease["client"], client))
            if lease["expires_at"] <= now:
                raise RuleError("%s 的租约已于 %s 到期，无需释放"
                                % (fmt_ipv4(ip), from_epoch(lease["expires_at"])))
            conn.execute("DELETE FROM leases WHERE ip=?", (ip,))
            self._event(conn, now, T_RELEASE_OK, ip, "%s 释放" % client)
            extra = "（区间内占用减少）" if self.in_retire_range(ip) else ""
            return {"ok": True, "type": T_RELEASE_OK, "ip": ip,
                    "message": "已释放 %s%s" % (fmt_ipv4(ip), extra)}

    def auto_renew(self, client):
        client = (client or "").strip() or "终端"
        with self.tx() as conn:
            row = conn.execute(
                "SELECT ip FROM leases WHERE client=? AND state='active' "
                "AND expires_at>? ORDER BY ip LIMIT 1",
                (client, int(self.cfg("clock")))).fetchone()
            if row is None:
                raise RuleError("%s 没有可续租的有效租约" % client)
            ip = row["ip"]
        return self.renew(client, fmt_ipv4(ip))

    def auto_release(self, client):
        client = (client or "").strip() or "终端"
        with self.tx() as conn:
            row = conn.execute(
                "SELECT ip FROM leases WHERE client=? AND state='active' "
                "AND expires_at>? ORDER BY ip LIMIT 1",
                (client, int(self.cfg("clock")))).fetchone()
            if row is None:
                raise RuleError("%s 没有可释放的有效租约" % client)
            ip = row["ip"]
        return self.release(client, fmt_ipv4(ip))

    def reset(self):
        """清空演练数据，恢复默认配置与当前时钟。"""
        with self.tx() as conn:
            for table in ("leases", "reservations", "events"):
                conn.execute("DELETE FROM %s" % table)
            for key, value in DEFAULT_CONFIG.items():
                self._set(conn, key, value)
            self._set(conn, "clock", int(time.time()))


class OfferCleaner:
    """后台分批清理过期邀约的守护线程。

    生命周期与 Web 进程一致（``app.py`` 启动时 ``start()``）：

    * 启动后立刻进入清理循环，因此服务重启（包括清理途中被杀）后，
      残留在 ``leases`` 表里的过期邀约积压会被自动续清；
    * 每批调用 :meth:`Store.cleanup_expired_offers`，一批一个短写事务；
      删满一批说明可能还有积压，立即继续下一批，不做无谓等待；
    * 删不满一批时在 ``wake`` 事件上等待 ``idle_interval`` 秒；
      ``Store.tick`` 提交新时钟后 Web 层调用 :meth:`wake` 立即唤醒；
    * 单批出错只记录到 ``last_error`` 并退避，线程不会因瞬时数据库
      错误退出，下一轮继续尝试。
    """

    def __init__(self, store, batch_size=OFFER_CLEANUP_BATCH,
                 idle_interval=OFFER_CLEANUP_IDLE):
        self.store = store
        self.batch_size = max(1, int(batch_size))
        self.idle_interval = max(0.0, float(idle_interval))
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread = None
        self.deleted_total = 0
        self.batches = 0
        self.last_error = ""

    def start(self):
        if self._thread is not None and self._thread.is_alive():
            return self
        self._stop.clear()
        self._wake.clear()
        self._thread = threading.Thread(
            target=self._run, name="offer-cleaner", daemon=True)
        self._thread.start()
        return self

    def wake(self):
        """通知有新的快进 / 新积压，立刻检查一批。"""
        self._wake.set()

    def stop(self, timeout=2.0):
        self._stop.set()
        self._wake.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout)

    def status(self):
        return {
            "alive": bool(self._thread is not None and self._thread.is_alive()),
            "batch_size": self.batch_size,
            "deleted_total": self.deleted_total,
            "batches": self.batches,
            "last_error": self.last_error,
        }

    def _run(self):
        while not self._stop.is_set():
            try:
                deleted = self.store.cleanup_expired_offers(self.batch_size)
                if deleted:
                    self.deleted_total += deleted
                    self.batches += 1
                    self.last_error = ""
                    if deleted >= self.batch_size:
                        # 整批删满：大概率还有积压，连续删批
                        continue
            except Exception as exc:  # 后台清理线程必须存活到进程结束
                self.last_error = "%s: %s" % (type(exc).__name__, exc)
                self._stop.wait(1.0)
                continue
            # 本批不足上限：积压可能已清完，等待 tick 唤醒或定时轮询
            self._wake.wait(self.idle_interval)
            self._wake.clear()
