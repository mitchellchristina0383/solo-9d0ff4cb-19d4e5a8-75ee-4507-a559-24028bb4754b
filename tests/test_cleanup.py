"""过期邀约后台分批清理的自测。

覆盖本次改造的关键不变量：

* 快进（tick）只提交时钟，不在请求内删行；过期邀约仍在库里但所有判定
  与租约表展示都把它们视为已删除；
* 到期的正式租约（active）原样保留，租约表显示“已到期”，且仍阻塞改池；
* 积压的过期邀约不阻塞改池（guard 只统计“非过期邀约”的记录）；
* 后台 Cleaner 一边分批删除，一边可以在同一地址上申请 / 确认新邀约与
  正式租约，新记录不会被清理线程误删；
* 清理途中“重启服务”（停掉 Cleaner 与连接、用同一 DB 新建 Store）后，
  新 Cleaner 启动即续清，积压最终归零，正式租约不受影响；
* 连续快进后积压仍能清完。
"""
import os
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import store as domain  # noqa: E402

POOL_START = 0xC0000201  # 192.0.2.1
NOW = 1700000000
LEASE = 600


def ip_at(offset):
    return domain.fmt_ipv4(POOL_START + offset)


def seed_offers(store, count, expiry=NOW + 300, start_offset=0, client_prefix="backlog"):
    """在一个写事务里批量插入 count 条邀约（模拟历史上大量 Offer 堆积）。"""
    with store.tx() as conn:
        for i in range(count):
            ip = POOL_START + start_offset + i
            conn.execute(
                "INSERT INTO leases(ip,state,expires_at,lease_until,client,note) "
                "VALUES(?,?,?,?,?,?)",
                (ip, "offered", expiry, expiry,
                 "%s-%d" % (client_prefix, i), "批量积压"))


def seed_active(store, offset, expiry, client="legacy-lease"):
    store.conn.execute(
        "INSERT INTO leases(ip,state,expires_at,lease_until,client,note) "
        "VALUES(?,?,?,?,?,?)",
        (POOL_START + offset, "active", expiry, expiry, client, ""))


def wait_until(predicate, timeout=30.0, interval=0.02):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


class TickSemantics(unittest.TestCase):
    def setUp(self):
        self.path = os.path.join(tempfile.mkdtemp(), "drill.db")
        self.s = domain.Store(self.path, default_clock=NOW)
        self.s.configure_pool("192.0.2.1", "254", str(LEASE))
        self.cleaner = None

    def tearDown(self):
        if self.cleaner is not None:
            self.cleaner.stop()
        self.s.conn.close()

    def test_tick_commits_clock_without_deleting_and_page_hides_offers(self):
        for off in (3, 4, 5):
            self.s.apply("c%d" % off, ip_at(off))  # 邀约到期 NOW+300
        self.s.plan_retire(ip_at(3), ip_at(5),
                            domain.from_epoch(NOW + 60))
        new_clock = self.s.tick(301)  # 一口气越过三个邀约到期点
        self.assertEqual(new_clock, NOW + 301)

        # 请求没有同步删除：物理行还在，待清理计数为 3
        self.assertEqual(self.s.pending_offer_count(), 3)
        # 租约表立即隐藏过期邀约（返回的 ip 是整数主键）
        shown_ips = [row["ip"] for row in self.s.leases()]
        for off in (3, 4, 5):
            self.assertNotIn(POOL_START + off, shown_ips)
        # 交接判定同样视其为已删除：区间无占用且时钟已过交接时刻
        ready, note, blockers = self.s.handover_status()
        self.assertTrue(ready, note)
        self.assertEqual(blockers, [])

        # 后台 / 同步分批清理后物理行消失
        result = self.s.drain_expired_offers(batch_size=2)
        self.assertEqual(result["deleted"], 3)
        self.assertEqual(self.s.pending_offer_count(), 0)
        for off in (3, 4, 5):
            self.assertIsNone(self.s.conn.execute(
                "SELECT 1 FROM leases WHERE ip=?", (POOL_START + off,)).fetchone())

    def test_expired_active_lease_stays_visible_and_blocks_pool_change(self):
        seed_active(self.s, 10, NOW + 100)   # 正式租约，后于... 先注入
        self.s.tick(301)                      # 时钟越过其到期点
        states = {row["ip"]: row["state"] for row in self.s.leases()}
        self.assertEqual(states[POOL_START + 10], "expired",
                         "到期的正式租约照旧保留并显示已到期")
        self.assertEqual(self.s.pending_offer_count(), 0)
        with self.assertRaises(domain.RuleError):
            self.s.configure_pool("192.0.2.1", "12", "600")

    def test_pool_change_allowed_during_offer_backlog(self):
        seed_offers(self.s, 200)             # 占用偏移 0..199 的过期邀约
        self.s.tick(301)
        self.assertEqual(self.s.pending_offer_count(), 200)

        # 旧逻辑这里会因 COUNT(*) FROM leases > 0 拒绝；现在过期邀约不算记录
        self.s.configure_pool("192.0.2.1", "254", "600")
        self.assertEqual(self.s.state()["pool_size"], 254)

        drained = self.s.drain_expired_offers(batch_size=50)
        self.assertEqual(drained["deleted"], 200)
        self.assertEqual(self.s.pending_offer_count(), 0)

        # 改池后重新用址照常
        offer = self.s.apply("new-terminal", "")
        self.assertTrue(POOL_START <= offer["ip"] <= POOL_START + 253)
        self.assertEqual(offer["type"], domain.T_OFFER_OK)
        confirmed = self.s.confirm("new-terminal", domain.fmt_ipv4(offer["ip"]))
        self.assertEqual(confirmed["type"], domain.T_CONFIRM_OK)

    def test_pool_shrink_with_backlog_outside_new_range_then_drain(self):
        s = domain.Store(os.path.join(tempfile.mkdtemp(), "big.db"),
                         default_clock=NOW)
        try:
            s.configure_pool("192.0.2.1", "1000", str(LEASE))
            seed_offers(s, 600)               # 偏移 0..599
            s.tick(301)
            self.assertEqual(s.pending_offer_count(), 600)
            # 积压中改池并缩小到 254：旧区间外的过期邀约行仍待清理
            s.configure_pool("192.0.2.1", "254", "600")
            self.assertEqual(s.state()["pool_end_text"], "192.0.2.254")
            self.assertEqual(s.drain_expired_offers(batch_size=100)["deleted"], 600)
            self.assertEqual(s.pending_offer_count(), 0)
            self.assertEqual(
                s.conn.execute("SELECT COUNT(*) FROM leases").fetchone()[0], 0)
        finally:
            s.conn.close()


class CleanerConcurrency(unittest.TestCase):
    def setUp(self):
        self.path = os.path.join(tempfile.mkdtemp(), "clean.db")
        self.s = domain.Store(self.path, default_clock=NOW)
        self.s.configure_pool("192.0.2.1", "6000", str(LEASE))
        self.cleaner = None

    def tearDown(self):
        if self.cleaner is not None:
            self.cleaner.stop()
        self.s.conn.close()

    def test_cleaner_drains_while_same_addresses_reused(self):
        count = 4000
        seed_offers(self.s, count)           # 全部邀约到期 NOW+300
        self.s.tick(1000)                    # 时钟 NOW+1000，全部过期
        self.assertEqual(self.s.pending_offer_count(), count)

        self.cleaner = domain.OfferCleaner(
            self.s, batch_size=100, idle_interval=0.01).start()

        # 清理进行中，在一批分散的积压地址上重新申请 + 确认
        reused_offsets = list(range(0, count, 137))[:25]
        self.assertGreaterEqual(len(reused_offsets), 20)
        for off in reused_offsets:
            text = ip_at(off)
            offer = self.s.apply("reuse-%d" % off, text)
            self.assertEqual(offer["type"], domain.T_OFFER_OK, (off, offer))
            confirmed = self.s.confirm("reuse-%d" % off, text)
            self.assertEqual(confirmed["type"], domain.T_CONFIRM_OK, (off, confirmed))

        self.assertTrue(wait_until(lambda: self.s.pending_offer_count() == 0),
                        "后台清理应最终清空积压；last_error=%s"
                        % self.cleaner.last_error)

        # 每个复用地址都是完好的正式租约，到期 = 当前时钟 + 租期
        for off in reused_offsets:
            row = self.s.conn.execute(
                "SELECT state, client, expires_at FROM leases WHERE ip=?",
                (POOL_START + off,)).fetchone()
            self.assertIsNotNone(row, "复用地址 %s 不应被清理" % ip_at(off))
            self.assertEqual(row["state"], "active")
            self.assertEqual(row["client"], "reuse-%d" % off)
            self.assertEqual(row["expires_at"], NOW + 1000 + LEASE)

        # 其余积压行全部删完；每个地址只剩复用后的租约行
        remaining = self.s.conn.execute("SELECT COUNT(*) FROM leases").fetchone()[0]
        self.assertEqual(remaining, len(reused_offsets))
        self.assertGreater(self.cleaner.deleted_total, 0)
        self.assertEqual(self.cleaner.last_error, "")

    def test_continuous_fast_forwards_still_drain(self):
        seed_offers(self.s, 2000)
        self.cleaner = domain.OfferCleaner(
            self.s, batch_size=100, idle_interval=0.01).start()
        self.s.tick(301)
        self.s.tick(10000)                   # 连续第二次大跳快进
        self.assertTrue(wait_until(lambda: self.s.pending_offer_count() == 0),
                        "连续快进后积压仍应清完")
        self.assertEqual(
            self.s.conn.execute(
                "SELECT COUNT(*) FROM leases WHERE state='offered'").fetchone()[0],
            0)


class RestartRecovery(unittest.TestCase):
    def test_restart_mid_cleanup_resumes_and_keeps_formal_leases(self):
        path = os.path.join(tempfile.mkdtemp(), "restart.db")
        s1 = domain.Store(path, default_clock=NOW)
        s1.configure_pool("192.0.2.1", "5000", str(LEASE))
        seed_offers(s1, 3000)                          # 偏移 0..2999 的过期邀约
        seed_active(s1, 3001, NOW + 5000, "keep-future")   # 未到期正式租约
        seed_active(s1, 3002, NOW + 10, "keep-expired")    # 已到期正式租约
        s1.tick(301)                                  # 邀约全部过期

        cleaner1 = domain.OfferCleaner(s1, batch_size=50, idle_interval=0.01).start()
        self.assertTrue(wait_until(lambda: cleaner1.batches >= 3),
                        "应观察到清理已经开始")
        self.assertGreater(s1.pending_offer_count(), 0, "清理途中应有剩余积压")
        # 模拟清理中服务被杀：停线程、关连接（WAL 数据已落盘）
        cleaner1.stop()
        s1.conn.close()

        # 模拟重启：同一 SQLite 文件 / 同一数据卷，新进程内的新 Store + Cleaner
        s2 = domain.Store(path)
        try:
            cleaner2 = domain.OfferCleaner(s2, batch_size=50, idle_interval=0.01).start()
            self.assertTrue(wait_until(lambda: s2.pending_offer_count() == 0),
                            "重启后应自动续清完积压；last_error=%s"
                            % cleaner2.last_error)
            cleaner2.stop()

            self.assertEqual(
                s2.conn.execute(
                    "SELECT COUNT(*) FROM leases WHERE state='offered' "
                    "AND expires_at<=?", (NOW + 301,)).fetchone()[0], 0)

            future = s2.conn.execute(
                "SELECT state, expires_at, client FROM leases WHERE ip=?",
                (POOL_START + 3001,)).fetchone()
            self.assertEqual((future["state"], future["expires_at"], future["client"]),
                             ("active", NOW + 5000, "keep-future"))
            expired = s2.conn.execute(
                "SELECT state, expires_at, client FROM leases WHERE ip=?",
                (POOL_START + 3002,)).fetchone()
            self.assertEqual((expired["state"], expired["expires_at"],
                              expired["client"]),
                             ("active", NOW + 10, "keep-expired"),
                             "到期正式租约不得被清理")

            states = {row["ip"]: row["state"] for row in s2.leases()}
            self.assertEqual(states[POOL_START + 3002], "expired")
            self.assertEqual(states[POOL_START + 3001], "active")
            for off in (0, 1, 1500, 2999):
                self.assertNotIn(POOL_START + off, states)
        finally:
            s2.conn.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
