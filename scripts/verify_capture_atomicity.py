#!/usr/bin/env python3
"""``/api/v1/captures`` 观测 ID 原子性修复的 HTTP 自测脚本。

对正在运行的服务（Docker Compose 的 8000 端口，或本地 uvicorn）逐条验证
值班事故口径，全部断言通过时 ``EXIT=0``：

1. 批内同号同内容只存一条；批内同号异内容 409 且整批退回（新解析器不出现）；
2. append 与该解析器已有同号记录冲突时，批次中“先处理的记录”也不残留，
   查询与溯源继续使用旧名称 / 旧摘要，且溯源不会误报 SAME_INSTANT 冲突；
3. 同号同内容重复上报幂等；
4. replace 只核对本批：允许与旧摘要同号不同内容；本批同号异内容则整批退回、
   上一次成功的 replace 结果保留；
5. /docs 与 /openapi.json 已携带新语义说明，/api/v1/meta 列出新诊断码。

写盘故障（CAPTURE_PERSIST_FAILED）的确定性故障注入由
``tests/test_captures_atomicity.py`` 中的 ``FlakyWriteStore`` 覆盖；
本脚本只走真实 HTTP。

用法::

    BASE_URL=http://127.0.0.1:8000 python3 scripts/verify_capture_atomicity.py
"""

from __future__ import annotations

import os
import sys
import time
import uuid

import httpx

BASE_URL = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")

_passed = 0
_failed = 0


def check(name: str, ok: bool, detail: str = "") -> None:
    global _passed, _failed
    if ok:
        _passed += 1
        print(f"  [PASS] {name}" + (f" — {detail}" if detail else ""))
    else:
        _failed += 1
        print(f"  [FAIL] {name}" + (f" — {detail}" if detail else ""))


def obs(oid: str, *, ts: str = "2026-12-06T04:00:00Z", qname: str = "dup.cf.test",
        value: str = "203.0.113.1", rem: int = 300) -> dict:
    return {"observation_id": oid, "ts": ts, "qname": qname,
            "qtype": "A", "value": value, "ttl_remaining": rem}


def wait_health(client: httpx.Client, tries: int = 30) -> None:
    for _ in range(tries):
        try:
            r = client.get("/health", timeout=2)
            if r.status_code == 200:
                print(f"[OK] 服务健康：{r.json()['counts']}")
                return
        except httpx.HTTPError:
            pass
        time.sleep(1)
    print(f"[FATAL] 无法连接 {BASE_URL}/health")
    sys.exit(2)


def main() -> int:
    run = uuid.uuid4().hex[:8]
    with httpx.Client(base_url=BASE_URL, timeout=30) as c:
        wait_health(c)

        print("\n== 0. /docs 与 OpenAPI 语义说明 ==")
        docs = c.get("/docs")
        check("GET /docs 200 Swagger UI", docs.status_code == 200 and "Swagger UI" in docs.text,
              f"HTTP {docs.status_code}")
        spec = c.get("/openapi.json").json()
        post_desc = spec["paths"]["/api/v1/captures"]["post"].get("description", "")
        check("OpenAPI 描述包含冲突退回/写盘原子语义",
              "CAPTURE_ID_CONFLICT" in post_desc and "整批退回" in post_desc)
        meta_codes = c.get("/api/v1/meta").json()["reason_codes"]
        check("/meta 列出 CAPTURE_ID_CONFLICT / CAPTURE_PERSIST_FAILED",
              "CAPTURE_ID_CONFLICT" in meta_codes and "CAPTURE_PERSIST_FAILED" in meta_codes)

        print("\n== 1. 批内重号：同号同内容只存一条 ==")
        r_dup = f"r-verify-dup-{run}"
        r = c.post("/api/v1/captures", json={"resolver_id": r_dup, "resolver_name": "批内重号",
                                             "observations": [obs("d1"), obs("d1")]})
        check("批内同号同内容 POST 200", r.status_code == 200, r.text[:200])
        body = r.json()
        check("响应 total=1 / deduplicated=1", body.get("total") == 1 and body.get("deduplicated") == 1,
              f"total={body.get('total')} dedup={body.get('deduplicated')}")
        got = c.get("/api/v1/captures", params={"resolver_id": r_dup}).json()
        check("查询只有一条 d1", got["count"] == 1 and got["observations"][0]["observation_id"] == "d1")

        print("\n== 2. 批内同号异内容：409 整批退回，解析器不出现 ==")
        r_inner = f"r-verify-inner-{run}"
        r = c.post("/api/v1/captures", json={"resolver_id": r_inner,
                                             "observations": [obs("x1", value="203.0.113.1", rem=300),
                                                               obs("x1", value="203.0.113.2", rem=280)]})
        check("批内同号异内容 POST 409 CAPTURE_ID_CONFLICT",
              r.status_code == 409 and r.json()["error"]["code"] == "CAPTURE_ID_CONFLICT",
              f"HTTP {r.status_code} {r.text[:160]}")
        g = c.get("/api/v1/captures", params={"resolver_id": r_inner})
        check("冲突后 GET 该解析器 404", g.status_code == 404)
        ids = {x["resolver_id"] for x in c.get("/api/v1/resolvers").json()["resolvers"]}
        check("解析器列表中无被退回的新解析器", r_inner not in ids)

        print("\n== 3. append 与已有同号冲突：先处理记录不残留，溯源不误报 ==")
        r_conf = f"r-verify-conf-{run}"
        r = c.post("/api/v1/captures", json={"resolver_id": r_conf, "resolver_name": "冲突值班解析器",
                                             "observations": [obs("z1", value="203.0.113.1", rem=300)]})
        check("基线批次 POST 200", r.status_code == 200, r.text[:200])
        bad = [
            obs("z-new-1", ts="2026-12-06T04:00:00Z", value="203.0.113.2", rem=280),
            obs("z1", ts="2026-12-06T04:01:00Z", value="198.51.100.9", rem=100),
        ]
        r = c.post("/api/v1/captures", json={"resolver_id": r_conf, "observations": bad})
        check("冲突批次 POST 409", r.status_code == 409 and r.json()["error"]["code"] == "CAPTURE_ID_CONFLICT",
              f"HTTP {r.status_code}")
        got = c.get("/api/v1/captures", params={"resolver_id": r_conf}).json()
        check("查询仍为旧名称且只有 z1",
              got["resolver_name"] == "冲突值班解析器" and got["count"] == 1
              and [o["observation_id"] for o in got["observations"]] == ["z1"],
              f"name={got.get('resolver_name')} ids={[o['observation_id'] for o in got['observations']]}")
        rep = c.post("/api/v1/investigations", json={"resolver_id": r_conf})
        check("冲突后溯源 POST 200", rep.status_code == 200, rep.text[:200])
        report = rep.json()
        codes = {f["code"] for f in report["findings"]}
        check("溯源观测数仍为 1", report["summary"]["observation_count"] == 1,
              f"count={report['summary']['observation_count']}")
        check("未产生 CAPTURE_CONFLICT_SAME_INSTANT 误报",
              "CAPTURE_CONFLICT_SAME_INSTANT" not in codes, f"codes={sorted(codes)}")
        seg_ids = [oid for seg in report["segments"] for oid in seg["observation_ids"]]
        check("报告中无残留记录 z-new-1", "z-new-1" not in seg_ids)

        print("\n== 4. 同号同内容重复上报幂等 ==")
        r_idem = f"r-verify-idem-{run}"
        batch = [obs("o1", ts="2026-12-06T02:00:00Z", qname="h.example.test",
                     value="192.0.2.1", rem=200),
                 obs("o2", ts="2026-12-06T02:01:00Z", qname="h.example.test",
                     value="192.0.2.1", rem=140)]
        c.post("/api/v1/captures", json={"resolver_id": r_idem, "observations": batch})
        again = c.post("/api/v1/captures", json={"resolver_id": r_idem, "observations": batch}).json()
        check("重复上报 total=2 且幂等匹配 2 条",
              again["total"] == 2 and again["idempotent_matches"] == 2 and again["added"] == 0,
              f"total={again['total']} idem={again.get('idempotent_matches')}")

        print("\n== 5. replace 只核对本批 ==")
        r_rep = f"r-verify-rep-{run}"
        c.post("/api/v1/captures", json={"resolver_id": r_rep, "resolver_name": "旧名称",
                                          "observations": [obs("o1", ts="2026-12-06T01:00:00Z",
                                                               qname="h.example.test", value="192.0.2.1", rem=300)]})
        r = c.post("/api/v1/captures", json={"resolver_id": r_rep, "resolver_name": "新名称", "mode": "replace",
                                             "observations": [
                                                 obs("o1", ts="2026-12-06T05:00:00Z", qname="h.example.test",
                                                     value="198.51.100.7", rem=120),
                                                 obs("o2", ts="2026-12-06T05:01:00Z", qname="h.example.test",
                                                     value="198.51.100.7", rem=60)]})
        check("replace 允许与旧摘要同号不同内容", r.status_code == 200 and r.json()["total"] == 2, r.text[:160])
        bad_rep = c.post("/api/v1/captures", json={"resolver_id": r_rep, "mode": "replace",
                                                   "observations": [obs("p1", value="203.0.113.1"),
                                                                     obs("p1", value="203.0.113.2", rem=280)]})
        check("replace 批内同号异内容 409",
              bad_rep.status_code == 409 and bad_rep.json()["error"]["code"] == "CAPTURE_ID_CONFLICT")
        kept = c.get("/api/v1/captures", params={"resolver_id": r_rep}).json()
        check("退回后保留上一次成功 replace（新名称 + o1/o2）",
              kept["resolver_name"] == "新名称" and [o["observation_id"] for o in kept["observations"]] == ["o1", "o2"])

    print(f"\n结果：{_passed} 通过 / {_failed} 失败  (BASE_URL={BASE_URL})")
    return 1 if _failed else 0


if __name__ == "__main__":
    sys.exit(main())
