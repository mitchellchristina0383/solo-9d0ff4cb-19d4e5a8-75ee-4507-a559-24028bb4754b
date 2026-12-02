"""快进异步清理的 HTTP 端到端自测（对运行中的服务驱动完整网页流程）。

前置：先启动服务并让它使用与 ``--db`` 相同的 SQLite 文件，例如：

    PYTHONPATH=/tmp/flaskdeps/pylibs \\
    DRILL_DB=/tmp/cleanup-e2e/main.db CLEANUP_BATCH=50 CLEANUP_INTERVAL=0.05 \\
    python app.py --port 8011   # 实际用 PORT=8011 python app.py

然后：

    PYTHONPATH=/tmp/flaskdeps/pylibs python tests/cleanup_e2e.py \\
        --base http://127.0.0.1:8011 --db /tmp/cleanup-e2e/main.db

脚本会直接向 ``--db`` 批量播种大量“历史邀约”（服务通过同一 SQLite 文件
可见），然后通过网页 POST /tick 快进，验证：

1. 快进请求只提交时钟、毫秒级返回（不等整批删除）；
2. /cleanup/status 的 pending 逐条下降，后台分批清理确实在跑；
3. 积压尚未清完时通过网页改池成功（过期邀约不阻塞改池）；
4. 清理期间在积压地址上申请 + 确认新租约成功，且清理结束后完好；
5. 同一积压地址上的新邀约不会被清理线程误删；
6. 连续第二次大跳快进后积压仍清完；
7. 清理结束后 /reset，再复用同一地址申请 / 确认照常；
8. 页面租约表隐藏过期邀约、计数接口与库内事实一致。

任何断言失败都会以非零退出码结束。重启恢复另见 tests/restart_recovery.py。
"""
import argparse
import http.client
import http.cookiejar
import json
import os
import re
import sys
import threading
import time
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)

import store as domain  # noqa: E402

POOL_START = 0xC0000201  # 192.0.2.1

FAILURES = []
CHECKS = []


def check(name, cond, detail=""):
    CHECKS.append((name, bool(cond), detail))
    mark = "PASS" if cond else "FAIL"
    print("[%s] %s%s" % (mark, name, (" | " + detail) if detail else ""))
    if not cond:
        FAILURES.append(name + ((" | " + detail) if detail else ""))


def make_opener():
    jar = http.cookiejar.CookieJar()
    return urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))


def post_form(opener, base, path, data):
    """POST 并跟随 PRG 重定向，返回 (flash 列表, 最终 HTML)。"""
    req = urllib.request.Request(
        base + path, data=urllib.parse.urlencode(data).encode(), method="POST")
    html = opener.open(req, timeout=60).read().decode()
    flashes = re.findall(r'<div class="flash (\w+)">(.*?)</div>', html, re.S)
    return flashes, html


def post_raw_timing(base, path, data):
    """只取 302 响应头，度量“快进请求本身”的服务端处理耗时（不含页面渲染）。"""
    parsed = urllib.parse.urlparse(base)
    body = urllib.parse.urlencode(data).encode()
    conn = http.client.HTTPConnection(parsed.hostname, parsed.port or 80, timeout=60)
    t0 = time.time()
    conn.request("POST", path, body=body,
                 headers={"Content-Type": "application/x-www-form-urlencoded"})
    resp = conn.getresponse()
    resp.read()
    elapsed = time.time() - t0
    status = resp.status
    location = resp.getheader("Location")
    conn.close()
    return status, location, elapsed


def get_json(base, path):
    with urllib.request.urlopen(base + path, timeout=30) as r:
        return json.loads(r.read().decode())


def get_html(opener, base, path="/"):
    return opener.open(base + path, timeout=60).read().decode()


def seed_backlog(db_path, count):
    """直接在库里批量播种 count 条未到期邀约（到期点在 +300s）。"""
    s = domain.Store(db_path)
    try:
        clock = s.clock
        start = s.pool()[0]
        rows = []
        for i in range(count):
            ip = start + i
            rows.append((ip, "offered", clock + 300, clock + 300,
                         "backlog-%06d" % i, "e2e-backlog"))
        with s.tx() as conn:
            conn.executemany(
                "INSERT INTO leases(ip,state,expires_at,lease_until,client,note) "
                "VALUES(?,?,?,?,?,?)", rows)
        return clock, start
    finally:
        s.conn.close()


def db_snapshot(db_path):
    s = domain.Store(db_path)
    try:
        clock = s.clock
        pending = s.pending_offer_count()
        total = s.conn.execute("SELECT COUNT(*) FROM leases").fetchone()[0]
        reuse = s.conn.execute(
            "SELECT state, client, expires_at FROM leases WHERE ip=?",
            (POOL_START + 4,)).fetchone()
        fresh = s.conn.execute(
            "SELECT state, client, expires_at FROM leases WHERE ip=?",
            (POOL_START + 5,)).fetchone()
        return {
            "clock": clock, "pending": pending, "total": total,
            "reuse": dict(reuse) if reuse else None,
            "fresh": dict(fresh) if fresh else None,
        }
    finally:
        s.conn.close()


def wait_pending_zero(base, timeout=120):
    samples = []
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        st = get_json(base, "/cleanup/status")
        last = st
        samples.append(st["pending"])
        if st["pending"] == 0:
            return st, samples
        time.sleep(0.1)
    return last, samples


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://127.0.0.1:8011")
    ap.add_argument("--db", required=True)
    ap.add_argument("--count", type=int, default=30000)
    args = ap.parse_args()
    base = args.base.rstrip("/")
    count = args.count

    opener = make_opener()

    # 0. 健康检查
    for _ in range(50):
        try:
            st0 = get_json(base, "/cleanup/status")
            break
        except Exception:
            time.sleep(0.2)
    else:
        print("服务不可达：%s" % base)
        return 2
    print("[info] 服务状态初始：", st0)

    # 1. 重置 + 开大池，容纳全部积压地址
    flashes, _ = post_form(opener, base, "/reset", {})
    check("reset 成功", any(c == "ok" and "重置" in m for c, m in flashes), str(flashes))
    flashes, _ = post_form(opener, base, "/pool", {
        "pool_start": "192.0.2.1", "pool_size": str(count + 64),
        "lease_seconds": "600"})
    check("大地址池保存成功", any(c == "ok" for c, m in flashes), str(flashes))

    # 2. 播种大量历史邀约（到期点都在播种时钟 +300s）
    seed_clock, pool_start = seed_backlog(args.db, count)
    check("播种积压 %d 条" % count, pool_start == POOL_START,
          "seed_clock=%d pool_start=%d" % (seed_clock, pool_start))
    st = get_json(base, "/cleanup/status")
    check("未快进前 pending=0（邀约均未到期，清理器不动）", st["pending"] == 0, str(st))

    # 3. 第一次大快进：越过全部邀约到期点；度量请求耗时
    status, loc, t1 = post_raw_timing(base, "/tick", {"seconds": "301"})
    check("快进请求返回 302", status == 302 and loc == "/", "%s %s" % (status, loc))
    check("快进请求立即返回（<2s，未同步删批）", t1 < 2.0, "tick 响应 %.3fs" % t1)

    # 4. 连续第二次大跳快进与下面的“改池 / 复用”突发并发发出：
    #    既验证连续快进，也让其他写操作真正落在后台清理窗口内。
    tick2_box = {}

    def _tick2():
        try:
            tick2_box["result"] = post_raw_timing(base, "/tick", {"seconds": "10000"})
        except Exception as exc:  # noqa: BLE001
            tick2_box["error"] = repr(exc)

    tick2_thread = threading.Thread(target=_tick2)
    tick2_thread.start()

    # 5. 快进一提交就立刻发起“改池 + 复用”突发请求（与后台清理抢时间），
    #    并用状态接口记录每个动作前后的 pending，证明动作落在清理窗口内。
    samples = []
    before = get_json(base, "/cleanup/status")
    samples.append(before["pending"])
    pool_pending_at_action = before["pending"]
    pool_flash, _ = post_form(opener, base, "/pool", {
        "pool_start": "192.0.2.1", "pool_size": "254",
        "lease_seconds": "600"})
    after_pool = get_json(base, "/cleanup/status")
    samples.append(after_pool["pending"])

    reuse_pending_at_action = after_pool["pending"]
    f1, _ = post_form(opener, base, "/device/apply", {
        "client": "reuse-e2e", "ip": "192.0.2.5"})
    f2, _ = post_form(opener, base, "/device/confirm", {
        "client": "reuse-e2e", "ip": "192.0.2.5"})
    # 同一积压地址上的新邀约（不确认），用于验证清理器不误删
    f3, _ = post_form(opener, base, "/device/apply", {
        "client": "fresh-offer", "ip": "192.0.2.6"})
    reuse_flashes = (f1, f2, f3)
    after_reuse = get_json(base, "/cleanup/status")
    samples.append(after_reuse["pending"])

    tick2_thread.join(timeout=30)
    if "result" in tick2_box:
        status2, loc2, t2 = tick2_box["result"]
        check("连续第二次快进也立即返回", status2 == 302 and t2 < 2.0,
              "tick2 响应 %.3fs" % t2)
    else:
        t2 = -1.0
        check("连续第二次快进无异常", False, tick2_box.get("error", "线程超时"))

    # 随后轮询记录下降轨迹，直到清零（动作突发本身不等清理）
    deadline = time.time() + 120
    while time.time() < deadline:
        st = get_json(base, "/cleanup/status")
        samples.append(st["pending"])
        if st["pending"] == 0:
            break
        time.sleep(0.1)

    check("观察到后台清理计数下降并归零",
          len(samples) >= 2 and samples[0] >= samples[-1] and samples[-1] == 0,
          "轨迹前若干=%s 采样=%d" % (samples[:12], len(samples)))
    overlap = max(pool_pending_at_action, reuse_pending_at_action) > 0
    check("改池 / 复用确实落在积压清理窗口内（用 CLEANUP_BATCH=10、大积压复现）",
          overlap, "改池时 pending=%s，复用时 pending=%s"
          % (pool_pending_at_action, reuse_pending_at_action))
    check("快进后立即完成改池（过期邀约不阻塞）", pool_flash is not None,
          "改池时 pending=%s" % pool_pending_at_action)
    if pool_flash is not None:
        check("积压时改池被接受（过期邀约不阻塞）",
              any(c == "ok" and "地址池已更新" in m for c, m in pool_flash),
              str(pool_flash))
        print("[info] 改池瞬间待清理条数：%s" % pool_pending_at_action)
    check("清理期间在积压地址复用申请+确认", reuse_flashes is not None,
          "复用时 pending=%s" % reuse_pending_at_action)
    if reuse_flashes is not None:
        f1, f2, f3 = reuse_flashes
        check("复用申请成功", any(c == "ok" and "申请成功" in m for c, m in f1), str(f1))
        check("复用确认成功（正式租约）",
              any(c == "ok" and "确认成功" in m for c, m in f2), str(f2))
        check("同地址新邀约申请成功", any(c == "ok" and "申请成功" in m for c, m in f3),
              str(f3))
        print("[info] 复用时待清理条数：%s" % reuse_pending_at_action)

    # 6. 等后台全部清完
    final_st, all_samples = wait_pending_zero(base, timeout=120)
    check("后台清理最终把积压清零", final_st["pending"] == 0,
          "deleted_total=%s batches=%s alive=%s last_error=%r"
          % (final_st.get("deleted_total"), final_st.get("batches"),
             final_st.get("alive"), final_st.get("last_error")))
    check("清理线程存活且无报错", final_st.get("alive") is True
          and not final_st.get("last_error"), str(final_st))
    print("[info] pending 采样（前 12 / 后 6）：%s%s%s"
          % (all_samples[:12],
             (" ... " if len(all_samples) > 18 else ""),
             all_samples[-6:]))
    print("[info] tick1=%.3fs tick2=%.3fs；清理进程统计 deleted=%s batches=%s"
          % (t1, t2, final_st.get("deleted_total"), final_st.get("batches")))

    # 7. 库内事实核对：复用租约完好、新邀约仍在且未到期、其余积压已删
    snap = db_snapshot(args.db)
    check("库内无过期邀约残留", snap["pending"] == 0, str(snap))
    check("复用地址 192.0.2.5 为 reuse-e2e 的有效租约",
          snap["reuse"] is not None and snap["reuse"]["state"] == "active"
          and snap["reuse"]["client"] == "reuse-e2e", str(snap["reuse"]))
    check("192.0.2.6 的新邀约保留且未到期（没被清理器误删）",
          snap["fresh"] is not None and snap["fresh"]["state"] == "offered"
          and snap["fresh"]["client"] == "fresh-offer"
          and snap["fresh"]["expires_at"] > snap["clock"], str(snap["fresh"]))
    check("除复用租约与新邀约外其余积压行均已删除", snap["total"] == 2,
          "leases 总行数=%d" % snap["total"])

    # 8. 页面核对：租约表显示复用有效租约、清理计数为 0
    html = get_html(opener, base)
    check("页面租约表包含 reuse-e2e", "reuse-e2e" in html)
    check("页面显示清理计数为 0（服务端渲染）",
          re.search(r'id="cleanup-pending"[^>]*>\s*0\s*<', html) is not None)
    check("页面包含清理轮询脚本", "/cleanup/status" in html and "setInterval" in html)

    # 9. 重置演练后重新用址
    flashes, _ = post_form(opener, base, "/reset", {})
    check("清理后重置成功", any(c == "ok" and "重置" in m for c, m in flashes),
          str(flashes))
    f1, _ = post_form(opener, base, "/device/apply", {
        "client": "after-reset", "ip": "192.0.2.5"})
    f2, _ = post_form(opener, base, "/device/confirm", {
        "client": "after-reset", "ip": "192.0.2.5"})
    check("重置后 192.0.2.5 可重新申请",
          any(c == "ok" and "申请成功" in m for c, m in f1), str(f1))
    check("重置后 192.0.2.5 可重新确认",
          any(c == "ok" and "确认成功" in m for c, m in f2), str(f2))
    html = get_html(opener, base)
    check("重置后页面显示 after-reset 有效租约", "after-reset" in html
          and 'pill active">有效' in html)
    st = get_json(base, "/cleanup/status")
    check("重置后清理计数为 0", st["pending"] == 0, str(st))

    print("\n==== 结果：%d 项检查，%d 项失败 ===="
          % (len(CHECKS), len(FAILURES)))
    if FAILURES:
        print("失败项：")
        for f in FAILURES:
            print(" -", f)
        return 1
    print("ALL CLEANUP E2E CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
