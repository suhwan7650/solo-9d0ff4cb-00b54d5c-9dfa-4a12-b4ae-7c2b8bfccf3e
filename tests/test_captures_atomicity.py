"""``/api/v1/captures`` 观测 ID 原子性回归测试。

锁定本轮修复的值班事故语义：

* append 核对本批内部 + 该解析器已有同号记录；replace 只核对本批；
* 同号同内容只存一条；同号异内容 409 且整批退回（先处理的记录也不残留）；
* 冲突 / 写盘失败后，查询与溯源继续使用此前的解析器名称与整份摘要；
* 写盘失败不落新批次，重启只恢复成功批次；恢复后的成功批次正常持久化；
* 上传与查询 / 溯源交错时，每次读到的都是提交前或提交后的整份摘要。
"""

from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app.engine import analyze_batch
from app.main import create_app
from app.store import Store, StoreError


def obs(oid: str, *, ts: str = "2026-12-06T04:00:00Z",
        qname: str = "dup.cf.test", value: str = "203.0.113.1",
        rem: int = 300) -> dict[str, Any]:
    return {"observation_id": oid, "ts": ts, "qname": qname,
            "qtype": "A", "value": value, "ttl_remaining": rem}


def post_captures(client: TestClient, resolver: str, observations: list[dict],
                  *, name: str | None = None, mode: str = "append"):
    body: dict[str, Any] = {"resolver_id": resolver, "mode": mode,
                            "observations": observations}
    if name is not None:
        body["resolver_name"] = name
    return client.post("/api/v1/captures", json=body)


# ---------------------------------------------------------------------------
# 批内重号
# ---------------------------------------------------------------------------

def test_inbatch_same_id_same_content_stored_once(client: TestClient):
    r = post_captures(client, "r-dup-same", [obs("d1"), obs("d1")], name="重号解析器")
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["total"] == 1
    assert body["received"] == 2 and body["deduplicated"] == 1 and body["added"] == 1

    got = client.get("/api/v1/captures", params={"resolver_id": "r-dup-same"}).json()
    assert got["count"] == 1
    assert [o["observation_id"] for o in got["observations"]] == ["d1"]
    assert got["resolver_name"] == "重号解析器"

    resolvers = client.get("/api/v1/resolvers").json()["resolvers"]
    assert any(x["resolver_id"] == "r-dup-same" and x["observation_count"] == 1
               for x in resolvers)


def test_inbatch_same_id_diff_content_rejects_entire_batch(client: TestClient):
    r = post_captures(client, "r-inner-conflict", [
        obs("x1", value="203.0.113.1", rem=300),
        obs("x1", value="203.0.113.2", rem=280),
    ], name="不应出现的名称")
    assert r.status_code == 409
    err = r.json()["error"]
    assert err["code"] == "CAPTURE_ID_CONFLICT"
    assert "x1" in err["message"]

    # 全新解析器：整批退回后查询 404，解析器列表里也不得出现空桶 / 新名称
    assert client.get("/api/v1/captures",
                      params={"resolver_id": "r-inner-conflict"}).status_code == 404
    resolvers = client.get("/api/v1/resolvers").json()["resolvers"]
    assert not any(x["resolver_id"] == "r-inner-conflict" for x in resolvers)

    audit = client.get("/api/v1/history/audit").json()["audit"]
    assert any(e["action"] == "captures.ingest" and e["ok"] is False
               and e["code"] == "CAPTURE_ID_CONFLICT" for e in audit)


# ---------------------------------------------------------------------------
# append 与已有同号记录：冲突整批回滚 + 溯源不误报
# ---------------------------------------------------------------------------

def test_append_conflict_with_existing_rolls_back_and_trace_uses_old_batch(client: TestClient):
    # 此前的成功批次：dup.cf.test 在 04:00:00 只有一条自洽观测
    ok = post_captures(client, "r-conf", [obs("z1", value="203.0.113.1", rem=300)],
                       name="冲突值班解析器")
    assert ok.status_code == 200, ok.text

    # 坏批次顺序：先一条“全新”观测（与 z1 同秒不同值，正是旧实现会先落库、
    # 进而让溯源误报 SAME_INSTANT 的记录），最后一条与已有 z1 同号异内容。
    bad_batch = [
        obs("z-new-1", ts="2026-12-06T04:00:00Z", value="203.0.113.2", rem=280),
        obs("z1", ts="2026-12-06T04:01:00Z", qname="dup.cf.test",
            value="198.51.100.9", rem=100),
    ]
    r = post_captures(client, "r-conf", bad_batch)
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "CAPTURE_ID_CONFLICT"

    # 查询继续使用此前的名称与整份摘要：只有 z1，先处理的 z-new-1 不得残留
    got = client.get("/api/v1/captures", params={"resolver_id": "r-conf"}).json()
    assert got["resolver_name"] == "冲突值班解析器"
    assert got["count"] == 1
    assert [o["observation_id"] for o in got["observations"]] == ["z1"]
    assert got["observations"][0]["value"] == "203.0.113.1"

    # 溯源同样只看到旧批次：不得出现由残留记录制造的同秒双值硬冲突
    rep = client.post("/api/v1/investigations", json={"resolver_id": "r-conf"})
    assert rep.status_code == 200, rep.text
    report = rep.json()
    assert report["summary"]["observation_count"] == 1
    codes = {f["code"] for f in report["findings"]}
    assert "CAPTURE_CONFLICT_SAME_INSTANT" not in codes
    for seg in report["segments"]:
        assert "z-new-1" not in seg["observation_ids"]


def test_append_same_id_same_content_against_existing_is_idempotent(client: TestClient):
    body = [obs("o1", ts="2026-12-06T02:00:00Z", qname="h.example.test",
                value="192.0.2.1", rem=200),
            obs("o2", ts="2026-12-06T02:01:00Z", qname="h.example.test",
                value="192.0.2.1", rem=140)]
    assert post_captures(client, "r-idem", body, name="幂等解析器").status_code == 200
    again = post_captures(client, "r-idem", body).json()
    assert again["total"] == 2
    assert again["added"] == 0 and again["idempotent_matches"] == 2
    assert again["deduplicated"] == 2


# ---------------------------------------------------------------------------
# replace 语义：只核对本批
# ---------------------------------------------------------------------------

def test_replace_only_checks_batch_internal_and_replaces_old_same_id(client: TestClient):
    assert post_captures(client, "r-rep", [
        obs("o1", ts="2026-12-06T01:00:00Z", qname="h.example.test",
            value="192.0.2.1", rem=300)], name="旧名称").status_code == 200

    # 新批次里的 o1 与“旧摘要的 o1”内容不同也允许：replace 不核对旧记录
    r = post_captures(client, "r-rep", [
        obs("o1", ts="2026-12-06T05:00:00Z", qname="h.example.test",
            value="198.51.100.7", rem=120),
        obs("o2", ts="2026-12-06T05:01:00Z", qname="h.example.test",
            value="198.51.100.7", rem=60),
    ], name="新名称", mode="replace")
    assert r.status_code == 200, r.text
    assert r.json()["total"] == 2

    got = client.get("/api/v1/captures", params={"resolver_id": "r-rep"}).json()
    assert got["resolver_name"] == "新名称"
    assert [o["observation_id"] for o in got["observations"]] == ["o1", "o2"]
    assert all(o["value"] == "198.51.100.7" for o in got["observations"])

    # replace 批次内部同号异内容 → 409，且上一次成功的 replace 结果保留
    bad = post_captures(client, "r-rep", [
        obs("p1", value="203.0.113.1", rem=300),
        obs("p1", value="203.0.113.2", rem=280),
    ], mode="replace")
    assert bad.status_code == 409
    assert bad.json()["error"]["code"] == "CAPTURE_ID_CONFLICT"
    kept = client.get("/api/v1/captures", params={"resolver_id": "r-rep"}).json()
    assert kept["resolver_name"] == "新名称"
    assert [o["observation_id"] for o in kept["observations"]] == ["o1", "o2"]


def test_replace_inbatch_same_id_same_content_stored_once(client: TestClient):
    r = post_captures(client, "r-rep-dup", [obs("q1"), obs("q1")], mode="replace")
    assert r.status_code == 200
    assert r.json()["total"] == 1 and r.json()["deduplicated"] == 1


# ---------------------------------------------------------------------------
# 写盘故障：内存 / 查询 / 溯源 / 重启都只保留成功批次
# ---------------------------------------------------------------------------

class FlakyWriteStore(Store):
    """前 ``fail_first`` 次候选原子写抛 OSError，之后恢复正常。"""

    def __init__(self, state_file: Path, fail_first: int = 1):
        super().__init__(state_file=state_file)
        self.write_calls = 0
        self.fail_first = fail_first

    def _atomic_write_state_locked(self, payload: dict[str, Any]) -> None:
        self.write_calls += 1
        if self.write_calls <= self.fail_first:
            raise OSError("simulated disk write failure (ENOSPC)")
        super()._atomic_write_state_locked(payload)


def test_persist_failure_store_level_keeps_previous_and_restart_only_success(tmp_path: Path):
    state = tmp_path / "state.json"
    seed = Store(state_file=state)
    seed.ingest_captures("r-w", [obs("a1", ts="2026-12-06T02:00:00Z",
                                      qname="h.example.test", value="192.0.2.1", rem=200)],
                         resolver_name="成功批次名称")
    del seed

    flaky = FlakyWriteStore(state, fail_first=1)
    with pytest.raises(StoreError) as ei:
        flaky.ingest_captures("r-w", [obs("b1", ts="2026-12-06T03:00:00Z",
                                          qname="h.example.test", value="203.0.113.99", rem=100)],
                              resolver_name="故障批次名称", mode="replace")
    assert ei.value.code == "CAPTURE_PERSIST_FAILED" and ei.value.status_code == 500

    # 进程内查询仍是旧名称 / 旧摘要
    q = flaky.query_captures("r-w")
    assert q is not None and q["resolver_name"] == "成功批次名称"
    assert [o["observation_id"] for o in q["observations"]] == ["a1"]

    # 磁盘上的状态文件也是旧成功批次（原子 replace 未发生）
    disk = json.loads(state.read_text(encoding="utf-8"))
    assert disk["captures"]["r-w"]["name"] == "成功批次名称"
    assert [o["observation_id"] for o in disk["captures"]["r-w"]["observations"]] == ["a1"]

    # “重启”后同样只看到成功批次
    reopened = Store(state_file=state)
    qr = reopened.query_captures("r-w")
    assert qr is not None and [o["observation_id"] for o in qr["observations"]] == ["a1"]

    # 故障解除后下一批成功；再重启保留的是成功批次而非失败批次
    flaky.ingest_captures("r-w", [obs("c1", ts="2026-12-06T04:00:00Z",
                                      qname="h.example.test", value="198.51.100.88", rem=60)],
                          resolver_name="恢复后名称", mode="replace")
    reopened2 = Store(state_file=state)
    q2 = reopened2.query_captures("r-w")
    assert q2 is not None and q2["resolver_name"] == "恢复后名称"
    assert [o["observation_id"] for o in q2["observations"]] == ["c1"]


def test_persist_failure_api_returns_500_and_trace_uses_old_summary(tmp_path: Path):
    state = tmp_path / "state.json"
    setup = FlakyWriteStore(state, fail_first=0)  # 首写正常，落基线批次 A
    setup.ingest_captures("r-api-w", [obs("a1", ts="2026-12-06T02:00:00Z",
                                          qname="h.example.test", value="192.0.2.1", rem=200)],
                          resolver_name="旧解析器名")
    del setup

    store = FlakyWriteStore(state, fail_first=1)  # 下一次候选写故障
    app = create_app(store=store, seed_on_start=False)
    with TestClient(app) as client:
        r = post_captures(client, "r-api-w", [
            obs("b1", ts="2026-12-06T03:00:00Z", qname="h.example.test",
                 value="203.0.113.99", rem=100)], name="新解析器名", mode="replace")
        assert r.status_code == 500
        assert r.json()["error"]["code"] == "CAPTURE_PERSIST_FAILED"

        got = client.get("/api/v1/captures", params={"resolver_id": "r-api-w"}).json()
        assert got["resolver_name"] == "旧解析器名"
        assert [o["observation_id"] for o in got["observations"]] == ["a1"]

        # 写盘故障后的溯源仍基于旧整份摘要
        rep = client.post("/api/v1/investigations", json={"resolver_id": "r-api-w"})
        assert rep.status_code == 200, rep.text
        report = rep.json()
        assert report["summary"]["observation_count"] == 1
        assert report["segments"][0]["observed_values"] == ["192.0.2.1"]

    disk = json.loads(state.read_text(encoding="utf-8"))
    assert [o["observation_id"] for o in disk["captures"]["r-api-w"]["observations"]] == ["a1"]


def test_sustained_disk_failure_still_allows_query_and_investigation(tmp_path: Path):
    """磁盘故障持续期间：上传仍明确 500，但查询/溯源不被报告落盘拖垮。"""
    state = tmp_path / "state.json"
    setup = Store(state_file=state)
    setup.ingest_captures("r-sustain", [obs("a1", ts="2026-12-06T02:00:00Z",
                                            qname="h.example.test", value="192.0.2.1", rem=200)],
                          resolver_name="持续故障前名称")
    del setup

    # 之后所有写操作都失败（读与内存操作正常），模拟磁盘满 / 目录只读的持续窗口
    store = FlakyWriteStore(state, fail_first=10**9)
    app = create_app(store=store, seed_on_start=False)
    with TestClient(app) as client:
        r = post_captures(client, "r-sustain", [
            obs("b1", ts="2026-12-06T03:00:00Z", qname="h.example.test",
                value="203.0.113.99", rem=100)], name="故障中名称", mode="replace")
        assert r.status_code == 500
        assert r.json()["error"]["code"] == "CAPTURE_PERSIST_FAILED"

        got = client.get("/api/v1/captures", params={"resolver_id": "r-sustain"}).json()
        assert got["resolver_name"] == "持续故障前名称"
        assert [o["observation_id"] for o in got["observations"]] == ["a1"]

        # 溯源必须照常返回整份旧摘要的分析结果（报告落盘失败被降级为内存+审计）
        rep = client.post("/api/v1/investigations", json={"resolver_id": "r-sustain"})
        assert rep.status_code == 200, rep.text
        report = rep.json()
        assert report["summary"]["observation_count"] == 1
        assert report["segments"][0]["observed_values"] == ["192.0.2.1"]
        inv_id = report["investigation_id"]
        assert client.get(f"/api/v1/investigations/{inv_id}").status_code == 200

        audit = client.get("/api/v1/history/audit").json()["audit"]
        assert any(e["code"] == "REPORT_PERSIST_FAILED" and e["ok"] is False for e in audit)


# ---------------------------------------------------------------------------
# 并发交错：每次查询 / 溯源使用提交前或提交后的整份摘要
# ---------------------------------------------------------------------------

def test_concurrent_ingest_query_and_investigation_snapshots_are_whole():
    store = Store()
    rid = "r-conc"
    store.ingest_captures(rid, [obs("base", ts="2026-12-06T01:00:00Z",
                                     qname="h.example.test", value="192.0.2.1", rem=300)])

    errors: list[BaseException] = []
    stop = threading.Event()

    def writer(w: int) -> None:
        try:
            batch = [
                obs(f"w{w}-{j}", ts=f"2026-12-06T02:{w:02d}:{j:02d}Z",
                    qname="h.example.test", value="192.0.2.1",
                    rem=max(100 - j * 10, 1))
                for j in range(5)
            ]
            store.ingest_captures(rid, batch, mode="append")
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    def reader() -> None:
        try:
            while not stop.is_set():
                bucket = store.query_captures(rid)
                assert bucket is not None
                ids = [o["observation_id"] for o in bucket["observations"]]
                # 提交后的桶内 observation_id 唯一、按时刻排序；计数必为某个已提交整份
                assert len(ids) == len(set(ids))
                ts_list = [o["ts"] for o in bucket["observations"]]
                assert ts_list == sorted(ts_list)
                assert bucket["count"] == len(ids)
                assert (len(ids) - 1) % 5 == 0
                # 溯源对它拿到的同一份快照跑完整引擎，观测数必须与快照一致
                rs = store.current_report_set()
                report = analyze_batch(report_set=rs, observations=bucket["observations"],
                                       resolver_id=rid, resolver_name=bucket["resolver_name"])
                assert report["summary"]["observation_count"] == bucket["count"]
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    writers = [threading.Thread(target=writer, args=(w,)) for w in range(8)]
    readers = [threading.Thread(target=reader) for _ in range(6)]
    for t in readers:
        t.start()
    for t in writers:
        t.start()
    for t in writers:
        t.join(timeout=30)
    stop.set()
    for t in readers:
        t.join(timeout=30)

    assert not errors, errors[:3]
    final = store.query_captures(rid)
    assert final is not None and final["count"] == 1 + 8 * 5
    assert len({o["observation_id"] for o in final["observations"]}) == final["count"]


def test_meta_documents_new_capture_codes(client: TestClient):
    meta = client.get("/api/v1/meta").json()
    codes = meta["reason_codes"]
    assert "CAPTURE_ID_CONFLICT" in codes
    assert "CAPTURE_PERSIST_FAILED" in codes

    spec = client.get("/openapi.json").json()
    desc = spec["paths"]["/api/v1/captures"]["post"].get("description", "")
    assert "CAPTURE_ID_CONFLICT" in desc and "整批退回" in desc
