"""清理途中重启服务的恢复自测（自包含：自行拉起 / 杀掉 / 重启 app.py）。

流程：
1. 在临时目录建 SQLite 库，播种 12000 条过期邀约积压，外加两条正式租约
   （一条未到期 active、一条已到期 active，验证清理器只删过期邀约）；
2. 以与 Docker 镜像相同的入口 ``python app.py`` 拉起服务（端口可用
   RESTART_TEST_PORT 覆盖，默认 8012），CLEANUP_BATCH=50 拉长清理窗口；
3. 通过网页 POST /tick 快进 301 秒，使全部邀约到期；
4. 轮询 /cleanup/status，观察到清理已开始且仍有大量积压时 ``kill -9``
   服务进程（模拟清理中崩溃 / 重启；WAL 中已提交的时钟与批次删除不丢）；
5. 用同一个 DRILL_DB 再次拉起服务 —— 新进程的 OfferCleaner 启动即 drain；
6. 轮询到 pending=0，然后直接核对库与页面：积压邀约全清，两条正式租约
   原样保留（含已到期那条，页面显示“已到期”）。

运行：
    PYTHONPATH=/path/to/flask-deps python3 tests/restart_recovery.py
服务端需要 Flask（与 requirements.txt 一致）；脚本本身只用标准库 + store。
"""
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
import http.client

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)

import store as domain  # noqa: E402

PORT = int(os.environ.get("RESTART_TEST_PORT", "8012"))
BASE = "http://127.0.0.1:%d" % PORT
NOW = 1796200000  # 固定演练时钟基准（仅用于播种；服务启动后以库内时钟为准）
COUNT = 12000
POOL_START = 0xC0000201
FORMAL_FUTURE_OFF = COUNT + 1   # 未到期正式租约偏移（避开积压区间）
FORMAL_EXPIRED_OFF = COUNT + 2  # 已到期正式租约偏移

FAILURES = []


def check(name, cond, detail=""):
    print("[%s] %s%s" % ("PASS" if cond else "FAIL", name,
                         (" | " + detail) if detail else ""))
    if not cond:
        FAILURES.append(name + ((" | " + detail) if detail else ""))


def status():
    with urllib.request.urlopen(BASE + "/cleanup/status", timeout=10) as r:
        return json.loads(r.read().decode())


def wait_health(timeout=40):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            return status()
        except Exception as exc:  # 服务还在启动
            last = exc
            time.sleep(0.25)
    raise RuntimeError("服务未在 %ds 内就绪：%r" % (timeout, last))


def tick(seconds):
    body = urllib.parse.urlencode({"seconds": str(seconds)}).encode()
    conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=30)
    conn.request("POST", "/tick", body=body,
                 headers={"Content-Type": "application/x-www-form-urlencoded"})
    resp = conn.getresponse()
    resp.read()
    code = resp.status
    conn.close()
    return code


def spawn(db_path, log_path):
    env = os.environ.copy()
    env.update({
        "DRILL_DB": db_path,
        "PORT": str(PORT),
        "CLEANUP_BATCH": "50",
        "CLEANUP_INTERVAL": "0.05",
    })
    log = open(log_path, "wb")
    proc = subprocess.Popen(
        [sys.executable, os.path.join(ROOT, "app.py")],
        cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
    return proc, log


def wait_pending(predicate, timeout=60):
    deadline = time.time() + timeout
    last = None
    samples = []
    while time.time() < deadline:
        try:
            last = status()
            samples.append(last["pending"])
            if predicate(last):
                return last, samples
        except Exception:
            pass
        time.sleep(0.1)
    return last, samples


def main():
    work = tempfile.mkdtemp(prefix="drill-restart-")
    db_path = os.path.join(work, "drill.db")
    log1 = os.path.join(work, "server1.log")
    log2 = os.path.join(work, "server2.log")
    print("[info] 工作目录：%s" % work)
    print("[info] DB：%s" % db_path)

    # ---- 播种：积压邀约 + 两条正式租约 ----
    s = domain.Store(db_path, default_clock=NOW)
    s.configure_pool("192.0.2.1", str(COUNT + 16), "600")
    clock = s.clock
    with s.tx() as conn:
        conn.executemany(
            "INSERT INTO leases(ip,state,expires_at,lease_until,client,note) "
            "VALUES(?,?,?,?,?,?)",
            [(POOL_START + i, "offered", clock + 300, clock + 300,
              "backlog-%05d" % i, "restart-backlog") for i in range(COUNT)])
    s.conn.execute(
        "INSERT INTO leases(ip,state,expires_at,lease_until,client,note) "
        "VALUES(?,?,?,?,?,?)",
        (POOL_START + FORMAL_FUTURE_OFF, "active", clock + 3600, clock + 3600,
         "keep-active", "正式租约-未到期"))
    s.conn.execute(
        "INSERT INTO leases(ip,state,expires_at,lease_until,client,note) "
        "VALUES(?,?,?,?,?,?)",
        (POOL_START + FORMAL_EXPIRED_OFF, "active", clock + 10, clock + 10,
         "keep-expired", "正式租约-已到期"))
    s.conn.close()
    print("[info] 播种完成：%d 条邀约 + 2 条正式租约，时钟=%d" % (COUNT, clock))

    proc1 = logf1 = proc2 = logf2 = None
    try:
        # ---- 第一次启动 + 网页快进 ----
        proc1, logf1 = spawn(db_path, log1)
        st = wait_health()
        check("第一次启动后状态接口可用", st["pending"] == 0, str(st))

        code = tick(301)
        check("网页 /tick 快进返回 302", code == 302, "status=%s" % code)

        # 等清理真正开始、且仍有过半积压时杀掉进程
        mid, samples = wait_pending(
            lambda d: 0 < d["pending"] < COUNT * 0.6, timeout=30)
        check("清理已在进行且中途仍有积压（具备重启恢复验证条件）",
              mid is not None and mid["pending"] > 0,
              "mid=%s 采样数=%d" % (mid, len(samples)))
        if mid:
            print("[info] kill -9 前 pending=%s，已删 %s 条 / %s 批；轨迹片段=%s"
                  % (mid["pending"], mid.get("deleted_total"),
                     mid.get("batches"), samples[-8:]))
        proc1.kill()
        proc1.wait(timeout=15)
        logf1.close()
        check("服务进程已被 kill -9（模拟清理中重启）", proc1.returncode is not None)
        proc1 = None

        time.sleep(0.8)  # 等端口释放 / WAL 恢复就绪

        # ---- 同一数据卷 / 同一 DB 重启 ----
        proc2, logf2 = spawn(db_path, log2)
        st = wait_health()
        print("[info] 重启后即刻状态：", st)
        check("重启后清理线程自动启动", st.get("alive") is True, str(st))

        final, samples2 = wait_pending(lambda d: d["pending"] == 0, timeout=90)
        check("重启后积压自动清完（pending=0）",
              final is not None and final["pending"] == 0,
              "final=%s 采样末尾=%s" % (final, samples2[-6:] if samples2 else None))
        check("重启后清理无报错", final is not None and not final.get("last_error"),
              str(final))

        # ---- 库内核对 ----
        s2 = domain.Store(db_path)
        try:
            cur_clock = s2.clock
            offered_left = s2.conn.execute(
                "SELECT COUNT(*) FROM leases WHERE state='offered'").fetchone()[0]
            expired_offered = s2.pending_offer_count()
            a = s2.conn.execute(
                "SELECT state,expires_at,client FROM leases WHERE ip=?",
                (POOL_START + FORMAL_FUTURE_OFF,)).fetchone()
            b = s2.conn.execute(
                "SELECT state,expires_at,client FROM leases WHERE ip=?",
                (POOL_START + FORMAL_EXPIRED_OFF,)).fetchone()
            total = s2.conn.execute("SELECT COUNT(*) FROM leases").fetchone()[0]
        finally:
            s2.conn.close()
        check("库内邀约行全部删除", offered_left == 0 and expired_offered == 0,
              "offered=%d pending=%d clock=%d" % (offered_left, expired_offered, cur_clock))
        check("未到期正式租约保留且到期时刻不变",
              a is not None and a["state"] == "active"
              and a["client"] == "keep-active" and a["expires_at"] == clock + 3600,
              str(dict(a) if a else None))
        check("已到期正式租约照旧保留（不被清理）",
              b is not None and b["state"] == "active"
              and b["client"] == "keep-expired" and b["expires_at"] == clock + 10,
              str(dict(b) if b else None))
        check("租约表只剩两条正式租约", total == 2, "total=%d" % total)

        # ---- 页面核对 ----
        html = urllib.request.urlopen(BASE + "/", timeout=30).read().decode()
        check("页面仍显示到期正式租约 keep-expired", "keep-expired" in html)
        check("页面把到期正式租约标为“已到期”", 'pill expired">已到期' in html)
        check("页面显示未到期正式租约 keep-active 为有效",
              "keep-active" in html and 'pill active">有效' in html)
        check("页面清理计数为 0",
              'id="cleanup-pending" class="mono">0</b>' in html
              or re_pending_zero(html))
    except Exception as exc:
        import traceback
        traceback.print_exc()
        check("重启恢复流程无异常", False, repr(exc))
    finally:
        if proc2 is not None:
            proc2.terminate()
            try:
                proc2.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc2.kill()
        if logf2 is not None:
            logf2.close()
        if proc1 is not None:
            proc1.kill()
            proc1.wait(timeout=10)
        if logf1 is not None:
            logf1.close()

    print("\n==== 重启恢复：%d 项失败 ====" % len(FAILURES))
    if FAILURES:
        for f in FAILURES:
            print(" -", f)
        print("服务日志保留在：%s" % work)
        return 1
    print("ALL RESTART RECOVERY CHECKS PASSED；日志目录：%s" % work)
    return 0


def re_pending_zero(html):
    import re
    return re.search(r'id="cleanup-pending"[^>]*>\s*0\s*<', html) is not None


if __name__ == "__main__":
    sys.exit(main())
