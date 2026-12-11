#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""通过 HTTP API 验证：
  1) steady 并发 -> 网页强杀 -> 重拉可查 全链路；
  2) 原样直采自锁诊断（存活线程 1 / 持锁线程=自身 / SIGTERM 不退 / 强制回收）；
  3) 停检温漂补正仅在 HOLD 受理，累计超 5 熔断，1 号 +2 放行 52 出单。
"""
import concurrent.futures
import json
import os
import signal
import subprocess
import sys
import threading
import time
import urllib.request

PORT = "8097"
DATA = "/tmp/aging-web3"
os.environ["AGING_DATA_DIR"] = DATA
os.environ["WEB_PORT"] = PORT


def post(path, obj=None):
    req = urllib.request.Request(
        "http://127.0.0.1:" + PORT + path,
        data=json.dumps(obj or {}).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    return json.load(urllib.request.urlopen(req, timeout=35))


def get(path):
    return json.load(urllib.request.urlopen("http://127.0.0.1:" + PORT + path,
                                            timeout=10))


def wait_for(pred, timeout=8.0, interval=0.1):
    end = time.time() + timeout
    while time.time() < end:
        v = pred()
        if v:
            return v
        time.sleep(interval)
    return None


def slot_of(snap, slot):
    return next((x for x in snap["slots"] if x["slot"] == slot), None)


def scenario_self_lock():
    print("\n--- 原样直采自锁诊断（HTTP） ---")
    post("/api/console/stop")
    post("/api/reset-data")
    print("start steady:", post("/api/console/start", {"mode": "steady"}))
    r = post("/api/dispatch", {"slot": 1, "segments": [15, 10], "hold_first": 1})
    print("dispatch1:", r)
    ok = wait_for(lambda: (lambda x: x and x["phase"] == "HOLD" and x["temp"] == 40)(
        slot_of(get("/api/snapshot"), 1)))
    print("at hold 40:", bool(ok))
    wpid = slot_of(get("/api/snapshot"), 1)["pid"]
    print("direct sample:", post("/api/direct-sample", {"slot": 1}))

    def locked():
        x = slot_of(get("/api/snapshot"), 1)
        ds = (x or {}).get("direct_sample") or {}
        return (x and ds.get("state") == "DEADLOCK" and x.get("thread_count") == 1
                and x.get("lock_holder_tid") == x.get("self_tid") == wpid)
    print("self-locked diag visible:", bool(wait_for(locked, 4.0)))
    x = slot_of(get("/api/snapshot"), 1)
    print("  pid/thread/lock-holder/self:",
          x["pid"], x.get("thread_count"), x.get("lock_holder_tid"), x.get("self_tid"))

    print("release while locked:", post("/api/release", {"slot": 1}))
    time.sleep(1.0)
    x = slot_of(get("/api/snapshot"), 1)
    print("still 40 & no report:", x["phase"] == "HOLD" and x["temp"] == 40
          and len(get("/api/snapshot")["reports"]) == 0)

    os.kill(wpid, signal.SIGTERM)
    time.sleep(0.8)
    s = get("/api/snapshot")
    x = slot_of(s, 1)
    print("SIGTERM ignored, no estop:", x["alive"] is True and x["phase"] == "HOLD"
          and x.get("term_sig") is None and x["proc_alive"] is True)

    print("reclaim:", post("/api/reclaim", {"slot": 1}))
    gone = wait_for(lambda: (lambda x: x and x["alive"] is False and not x["proc_alive"])(
        slot_of(get("/api/snapshot"), 1)), 2.0)
    time.sleep(0.3)
    s = get("/api/snapshot")
    x = slot_of(s, 1)
    print("reclaimed -> slot freed, no report:",
          bool(gone) and x["alive"] is False and x["proc_alive"] is False
          and len(s["reports"]) == 0)


def scenario_compensation():
    print("\n--- 停检温漂补正 / 熔断（HTTP） ---")
    post("/api/console/stop")
    post("/api/reset-data")
    print("start steady:", post("/api/console/start", {"mode": "steady"}))
    cpid = get("/api/snapshot")["console"]["pid"]
    with concurrent.futures.ThreadPoolExecutor(2) as ex:
        f1 = ex.submit(post, "/api/dispatch",
                       {"slot": 1, "segments": [15, 10], "hold_first": 1})
        f2 = ex.submit(post, "/api/dispatch",
                       {"slot": 2, "segments": [20, 15], "hold_first": 1})
        print("dispatch:", f1.result(), f2.result())

    ok = wait_for(lambda: (lambda s: slot_of(s, 1) and slot_of(s, 2)
                           and slot_of(s, 1)["phase"] == "HOLD"
                           and slot_of(s, 2)["phase"] == "HOLD")(get("/api/snapshot")))
    print("both hold 40/45:", bool(ok))

    # 并发四笔
    out = {}
    lock = threading.Lock()

    def pulse(slot, d):
        v = post("/api/compensate", {"slot": slot, "delta": d})
        with lock:
            out[(slot, d)] = v

    with concurrent.futures.ThreadPoolExecutor(4) as ex:
        futs = [ex.submit(pulse, 1, 3), ex.submit(pulse, 2, 4),
                ex.submit(pulse, 1, -1), ex.submit(pulse, 2, 3)]
        for f in futs:
            f.result()
    print("pulses:", {f"{k[0]}:{k[1]:+d}": v for k, v in out.items()})
    s = get("/api/snapshot")
    print("slot comps:", [(x["slot"], x["comp"], x["pulse_count"], x["trip"])
                          for x in s["slots"]])
    print("slot2 tripped stop 45:",
          bool(wait_for(lambda: (lambda s2: s2 and s2["phase"] == "ESTOP"
                                 and s2["temp"] == 45 and s2["term_sig"] == 15)(
              slot_of(get("/api/snapshot"), 2)), 2.0)))
    print("release 2 (tripped):", post("/api/release", {"slot": 2}))
    print("release 1:", post("/api/release", {"slot": 1}))
    ok = wait_for(lambda: (lambda x: x and x["phase"] == "DONE")(
        slot_of(get("/api/snapshot"), 1)), 10.0)
    s = get("/api/snapshot")
    x = slot_of(s, 1)
    rep = s["reports"][0]["data"] if s["reports"] else {}
    print("slot1 done at 52:", bool(ok) and x["temp"] == 52)
    print("report comp/pulses:", rep.get("compensation"), "temp_comp=", rep.get("temp_comp"))
    print("only one qualified report:", len(s["reports"]) == 1)
    print("console pid unchanged:", s["console"]["pid"] == cpid)


def main():
    subprocess.run(["rm", "-rf", DATA], check=True)
    web = subprocess.Popen(
        [sys.executable, "-I", "web/app.py"],
        stdout=open("/tmp/web3.log", "wb"), stderr=subprocess.STDOUT)
    try:
        for _ in range(40):
            try:
                get("/api/health")
                break
            except Exception:
                time.sleep(0.1)

        print("start steady:", post("/api/console/start", {"mode": "steady"}))
        with concurrent.futures.ThreadPoolExecutor(2) as ex:
            f1 = ex.submit(post, "/api/dispatch",
                           {"slot": 1, "segments": [15, 10], "hold_first": 1})
            f2 = ex.submit(post, "/api/dispatch",
                           {"slot": 2, "segments": [20, 15], "hold_first": 1})
            print("dispatch1:", f1.result())
            print("dispatch2:", f2.result())

        time.sleep(3)
        s = get("/api/snapshot")
        print("at first seg slots:",
              [(x["slot"], x["phase"], x["temp"], x["alive"]) for x in s["slots"]])
        print("stable threads:", s["console"]["state"]["thread_alive_count"])
        print("acceptors alive:", [a["alive"] for a in s["console"]["state"]["acceptors"]])
        print("reports:", len(s["reports"]))

        t0 = time.time()
        print("kill:", post("/api/console/kill"))
        time.sleep(1.2)
        s = get("/api/snapshot")
        print("after kill elapsed %.2fs" % (time.time() - t0))
        print("console running:", s["console"]["running"])
        print("slots:", [(x["slot"], x["phase"], x["temp"], x["alive"],
                          x.get("term_sig_name"), x["proc_alive"]) for x in s["slots"]])
        print("slot_workers in proc table:", s["proc_view"]["slot_workers"])
        print("reports:", len(s["reports"]))

        print("restart:", post("/api/console/start", {"mode": "steady"}))
        time.sleep(0.6)
        s = get("/api/snapshot")
        print("new console pid:", s["console"]["pid"])
        print("history slots loaded:",
              [(x["slot"], x["alive"], x["term_sig"]) for x in s["slots"]])

        scenario_self_lock()
        scenario_compensation()
    finally:
        if web.poll() is None:
            web.send_signal(signal.SIGTERM)
        web.wait(timeout=5)
        subprocess.run(["pkill", "-9", "-f", "aging_console"], check=False)
        subprocess.run(["pkill", "-9", "slot-worker"], check=False)


if __name__ == "__main__":
    main()
