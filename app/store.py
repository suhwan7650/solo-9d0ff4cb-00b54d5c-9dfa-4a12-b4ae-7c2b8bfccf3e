"""内存报告集合存储 + 可选 JSON 文件持久化。

设计要点：

* 实例清单、当前历史版本、抓包摘要、更正审计、已生成报告全部集中在一个
  带锁的 Store 中；
* 每次写入先做完整校验，任何失败都不改动现有数据（“错误更新保留原历史”），
  并把被拒尝试记入审计；
* 更正已有版本时，旧版本完整快照进入 ``revisions``，当前版本 ``revision+1``；
* 每次排查生成一份不可变的 :class:`ReportSet` 快照（按内容哈希命名），
  保证“整批排查使用同一份报告集合”，旧报告也可按 ID 复现。
"""

from __future__ import annotations

import hashlib
import json
import os
import threading
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

from .engine import ReportSet
from .models import CorrectionIn, InstanceIn, VersionIn
from .normalization import epoch_seconds, iso_z, normalize_name

SCHEMA_VERSION = 1


class StoreError(Exception):
    def __init__(self, code: str, message: str, status_code: int = 400):
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code


def canonical_instance(inst: InstanceIn) -> dict[str, Any]:
    return {
        "instance_id": inst.instance_id,
        "name": inst.name or inst.instance_id,
        "zones": list(inst.zones),
        "role": inst.role or "authoritative",
        "endpoints": list(inst.endpoints),
        "tags": dict(inst.tags),
    }


def canonical_record(v: VersionIn, instance_name: Optional[str] = None, revision: int = 1) -> dict[str, Any]:
    vf = epoch_seconds(v.valid_from)
    vt = epoch_seconds(v.valid_to) if v.valid_to is not None else None
    return {
        "record_uid": f"{v.instance_id}::{v.version_id or uuid.uuid4().hex[:8]}",
        "instance_id": v.instance_id,
        "instance_name": instance_name,
        "version_id": v.version_id or f"vid-{uuid.uuid4().hex[:8]}",
        "revision": revision,
        "qname": v.qname,
        "qtype": v.qtype,
        "value": v.value,
        "ttl": int(v.ttl),
        "valid_from": iso_z(vf),
        "valid_to": iso_z(vt) if vt is not None else None,
        "vf_epoch": vf,
        "vt_epoch": vt,
        "note": v.note,
        "updated_at": iso_z(),
    }


def canonical_observation(o: Any) -> dict[str, Any]:
    """把 CaptureObservationIn / dict 转为可持久化的规范 dict。"""
    if hasattr(o, "model_dump"):
        data = o.model_dump(mode="json")
    else:
        data = dict(o)
    return {
        "observation_id": data.get("observation_id") or f"obs-{uuid.uuid4().hex[:8]}",
        "ts": data["ts"] if isinstance(data["ts"], str) else iso_z(data["ts"]),
        "qname": normalize_name(data["qname"]),
        "qtype": str(data["qtype"]).upper(),
        "value": data["value"],
        "ttl_remaining": int(data["ttl_remaining"]),
    }


@dataclass
class AuditEvent:
    at: str
    action: str
    instance_id: Optional[str]
    ok: bool
    code: Optional[str]
    message: str


class Store:
    def __init__(self, state_file: Optional[str | Path] = None):
        self._lock = threading.RLock()
        self.state_file = Path(state_file) if state_file else None
        self.instances: dict[str, dict[str, Any]] = {}
        # key = (instance_id, version_id) -> 当前版本 record
        self.records: dict[tuple[str, str], dict[str, Any]] = {}
        self.revisions: list[dict[str, Any]] = []
        self.audit: list[dict[str, Any]] = []
        self.captures: dict[str, dict[str, Any]] = {}  # resolver_id -> {name, observations:[...]}
        self.reports: dict[str, dict[str, Any]] = {}
        self.snapshots: dict[str, ReportSet] = {}
        if self.state_file and self.state_file.exists():
            self._load()

    # ------------------------------------------------------------------ persist
    def _build_state_payload_locked(self, *, captures: Optional[dict[str, Any]] = None,
                                    audit: Optional[list[dict[str, Any]]] = None) -> dict[str, Any]:
        """构造完整持久化载荷。

        抓包原子提交时传入“提交后”的 ``captures`` / ``audit`` 候选，使磁盘
        写入可以先于内存提交；不传则使用当前 live 状态。
        """
        return {
            "schema_version": SCHEMA_VERSION,
            "instances": self.instances,
            "records": list(self.records.values()),
            "revisions": self.revisions,
            # 报告含完整结果，持久化以便重启后 GET；快照可由记录重建，不持久化
            "audit": self.audit[-500:] if audit is None else audit,
            "captures": self.captures if captures is None else captures,
            "reports": self.reports,
        }

    def _atomic_write_state_locked(self, payload: dict[str, Any]) -> None:
        """临时文件 + ``os.replace`` 原子替换状态文件。

        写入/替换失败时旧状态文件保持原样（tmp 残留不影响下次写入），
        调用方据此保证“写盘失败不提交新批次”。
        """
        if not self.state_file:
            return
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_file.with_suffix(".json.tmp")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False)
        os.replace(tmp, self.state_file)

    def _persist_locked(self, *, captures: Optional[dict[str, Any]] = None,
                        audit: Optional[list[dict[str, Any]]] = None) -> None:
        """原子落盘当前状态；抓包原子提交时可传入“提交后”的候选整份。"""
        if not self.state_file:
            return
        self._atomic_write_state_locked(
            self._build_state_payload_locked(captures=captures, audit=audit))

    def _load(self) -> None:
        try:
            with open(self.state_file, "r", encoding="utf-8") as fh:
                payload = json.load(fh)
        except (json.JSONDecodeError, OSError):
            return  # 损坏的状态文件不阻止启动（演示场景可重新 seed）
        self.instances = payload.get("instances", {})
        self.records = {(r["instance_id"], r["version_id"]): r for r in payload.get("records", [])}
        self.revisions = payload.get("revisions", [])
        self.audit = payload.get("audit", [])
        self.captures = payload.get("captures", {})
        self.reports = payload.get("reports", {})

    # ------------------------------------------------------------------ audit
    def _audit_event(self, action: str, instance_id: Optional[str], ok: bool, message: str,
                     code: Optional[str] = None) -> dict[str, Any]:
        return {
            "at": iso_z(), "action": action, "instance_id": instance_id,
            "ok": ok, "code": code, "message": message,
        }

    def _log(self, action: str, instance_id: Optional[str], ok: bool, message: str,
             code: Optional[str] = None) -> None:
        self.audit.append(self._audit_event(action, instance_id, ok, message, code))
        if len(self.audit) > 1000:
            self.audit = self.audit[-1000:]

    def _reject(self, action: str, instance_id: Optional[str], err: StoreError) -> None:
        self._log(action, instance_id, False, err.message, err.code)
        try:
            self._persist_locked()
        except OSError:
            pass

    # ------------------------------------------------------------------ instances
    def upsert_instances(self, insts: list[InstanceIn], mode: str = "merge") -> dict[str, Any]:
        with self._lock:
            if mode == "replace":
                self.instances.clear()
            for inst in insts:
                self.instances[inst.instance_id] = canonical_instance(inst)
            self._log("instances.upsert", None, True,
                      f"{'替换' if mode == 'replace' else '合并'}清单，共 {len(insts)} 台，当前 {len(self.instances)} 台")
            self._persist_locked()
            return {"mode": mode, "instance_count": len(self.instances),
                    "instances": list(self.instances.values())}

    def list_instances(self) -> list[dict[str, Any]]:
        with self._lock:
            return [self.instances[k] for k in sorted(self.instances)]

    def get_instance(self, instance_id: str) -> Optional[dict[str, Any]]:
        with self._lock:
            return self.instances.get(instance_id)

    # ------------------------------------------------------------------ history
    def add_versions(self, versions: list[VersionIn], scope_instance: Optional[str] = None) -> dict[str, Any]:
        """原子补报：全部校验通过才写入。"""
        with self._lock:
            prepared: list[dict[str, Any]] = []
            try:
                for v in versions:
                    if scope_instance is not None and v.instance_id != scope_instance:
                        raise StoreError("SCOPE_MISMATCH",
                                         f"路径实例 {scope_instance} 与版本归属 {v.instance_id} 不一致", 422)
                    inst = self.instances.get(v.instance_id)
                    if inst is None:
                        raise StoreError("UNKNOWN_INSTANCE",
                                         f"实例 {v.instance_id!r} 不在权威实例清单中；请先上报实例清单", 422)
                    vid = v.version_id or f"vid-{uuid.uuid4().hex[:8]}"
                    if (v.instance_id, vid) in self.records:
                        raise StoreError("VERSION_EXISTS",
                                         f"版本 {v.instance_id}/{vid} 已存在；更正请使用 PUT "
                                         f"/api/v1/history/{{instance_id}}/{{version_id}}", 409)
                    v.version_id = vid  # 回填，保证 canonical 一致
                    prepared.append(canonical_record(v, instance_name=inst["name"], revision=1))
            except StoreError as err:
                self._reject("history.add", scope_instance, err)
                raise

            for rec in prepared:
                self.records[(rec["instance_id"], rec["version_id"])] = rec
            self._log("history.add", scope_instance, True, f"补报 {len(prepared)} 个版本")
            self._persist_locked()
            return {"added": len(prepared), "versions": prepared,
                    "history_count": len(self.records)}

    def correct_version(self, instance_id: str, version_id: str, corr: CorrectionIn) -> dict[str, Any]:
        """更正单台实例的单个版本：旧版本入审计链，当前版本更新。"""
        with self._lock:
            key = (instance_id, version_id)
            old = self.records.get(key)
            if old is None:
                err = StoreError("VERSION_NOT_FOUND",
                                 f"历史版本 {instance_id}/{version_id} 不存在，无法更正；"
                                 f"如需新增请使用补报接口", 404)
                self._reject("history.correct", instance_id, err)
                raise err
            inst = self.instances.get(instance_id)
            try:
                new_v = VersionIn(
                    instance_id=instance_id, version_id=version_id,
                    qname=corr.qname, qtype=corr.qtype, value=corr.value, ttl=corr.ttl,
                    valid_from=corr.valid_from, valid_to=corr.valid_to, note=corr.note,
                )
                new_rec = canonical_record(new_v, instance_name=(inst or {}).get("name"),
                                            revision=int(old.get("revision", 1)) + 1)
            except Exception as exc:  # Pydantic ValidationError 等
                err = StoreError("INVALID_CORRECTION", f"更正内容校验失败：{exc}", 422)
                self._reject("history.correct", instance_id, err)
                raise err

            # 先归档旧历史（保留原历史），再替换当前版本
            self.revisions.append({
                "revision_id": f"rev-{uuid.uuid4().hex[:10]}",
                "at": iso_z(),
                "instance_id": instance_id,
                "version_id": version_id,
                "reason": corr.reason,
                "previous": dict(old),
                "current": dict(new_rec),
            })
            self.records[key] = new_rec
            self._log("history.correct", instance_id, True,
                      f"更正 {instance_id}/{version_id}：revision {old.get('revision', 1)}→{new_rec['revision']}"
                      + (f"；原因：{corr.reason}" if corr.reason else ""))
            self._persist_locked()
            return {"corrected": new_rec, "previous_revision": old.get("revision", 1),
                    "revision_count": len(self.revisions)}

    def list_history(self, instance_id: Optional[str] = None, qname: Optional[str] = None) -> list[dict[str, Any]]:
        with self._lock:
            out = list(self.records.values())
        if instance_id:
            out = [r for r in out if r["instance_id"] == instance_id]
        if qname:
            q = normalize_name(qname)
            out = [r for r in out if r["qname"] == q]
        return sorted(out, key=lambda r: (r["instance_id"], r["qname"], r["qtype"], r["valid_from"]))

    def list_revisions(self, instance_id: Optional[str] = None) -> list[dict[str, Any]]:
        with self._lock:
            if instance_id:
                return [r for r in self.revisions if r["instance_id"] == instance_id]
            return list(self.revisions)

    def list_audit(self, limit: int = 200) -> list[dict[str, Any]]:
        with self._lock:
            return list(self.audit[-limit:])

    # ------------------------------------------------------------------ captures
    def ingest_captures(self, resolver_id: str, observations: list[Any],
                        resolver_name: Optional[str] = None, mode: str = "append") -> dict[str, Any]:
        """原子上报一个递归解析器的抓包摘要。

        观测 ID 规则（值班口径）：

        * ``append``：同时核对**本批内部**的 observation_id 与该解析器
          **已有**的同号记录；``replace``：只核对**本批内部**（旧摘要整体
          被替换，不与旧同号记录比较）；
        * 同号且内容（时刻/域名/类型/值/剩余 TTL）相同 → **只存一条**：
          批内重号折叠、对已有同号记录幂等跳过；
        * 同号内容不同 → ``CAPTURE_ID_CONFLICT``(409)，**整批退回**：
          本方法在构造任何新状态前完成全部核对，冲突时内存与磁盘都保持
          上一版解析器名称和摘要；
        * 写盘出现 ``OSError`` → ``CAPTURE_PERSIST_FAILED``(500)：候选整份
          先写临时文件并原子 replace，失败时不提交内存；磁盘上仍是上一成功
          批次，后续写盘与重启都只会保留成功批次。

        校验、候选整份构造、落盘与内存提交都在同一把 ``RLock`` 内；提交是
        对 ``self.captures[resolver_id]`` 桶的一次性替换，因此并发的查询 /
        溯源在锁内拿到的永远是“提交前整份”或“提交后整份”快照。
        """
        if mode not in ("append", "replace"):
            raise StoreError("INVALID_MODE", f"mode 只支持 append / replace，收到 {mode!r}", 422)

        with self._lock:
            incoming = [canonical_observation(o) for o in observations]
            old_bucket = self.captures.get(resolver_id)
            old_observations = old_bucket["observations"] if old_bucket is not None else []
            previous_name = old_bucket.get("name") if old_bucket is not None else None
            target_name = resolver_name or previous_name or resolver_id

            # 1) 纯核对 + 构造提交后的完整观测列表；失败时 self 尚未被改动。
            try:
                final_observations, stats = _reconcile_capture_observations(
                    existing=old_observations, incoming=incoming, mode=mode)
            except StoreError as err:
                self._reject("captures.ingest", resolver_id, err)
                raise

            final_observations.sort(key=lambda o: (epoch_seconds(o["ts"]), o["observation_id"]))
            new_bucket: dict[str, Any] = {"name": target_name, "observations": final_observations}
            # 候选整份 captures：落盘成功前绝不赋给 self.captures。
            new_captures = dict(self.captures)
            new_captures[resolver_id] = new_bucket

            # 2) 把“含成功审计事件”的完整候选状态原子写盘。
            event = self._audit_event(
                "captures.ingest", resolver_id, True,
                f"{mode} 上报 {len(incoming)} 条：新增 {stats['added']} 条、"
                f"同号同内容折叠 {stats['deduped']} 条（其中对已有记录幂等 "
                f"{stats['idempotent']} 条）；解析器 {resolver_id} 提交后共 "
                f"{len(final_observations)} 条")
            prospective_audit = self.audit + [event]
            if len(prospective_audit) > 1000:
                prospective_audit = prospective_audit[-1000:]
            try:
                # 候选整份先原子落盘（此时 self.captures 仍是旧状态）。
                self._persist_locked(captures=new_captures, audit=prospective_audit[-500:])
            except OSError as exc:
                err = StoreError(
                    "CAPTURE_PERSIST_FAILED",
                    f"抓包摘要写盘失败（{type(exc).__name__}: {exc}）；本批未生效，"
                    f"查询与溯源继续使用解析器 {resolver_id!r} 此前的名称 "
                    f"{previous_name or resolver_id!r} 与 {len(old_observations)} 条摘要",
                    500)
                # 拒绝审计尽力落盘（_reject 内部吞掉二次写盘 OSError）；内存仍为旧状态。
                self._reject("captures.ingest", resolver_id, err)
                raise err

            # 3) 落盘成功后一次性提交内存：读侧只会看到旧整份或新整份。
            self.captures = new_captures
            self.audit = prospective_audit
            return {
                "resolver_id": resolver_id,
                "resolver_name": target_name,
                "mode": mode,
                "received": len(incoming),
                "accepted": len(incoming),  # 整批通过核对并被接受（去重明细见下）
                "added": stats["added"],
                "deduplicated": stats["deduped"],
                "idempotent_matches": stats["idempotent"],
                "total": len(final_observations),
                "observations": [dict(o) for o in final_observations],
            }

    def query_captures(self, resolver_id: str) -> Optional[dict[str, Any]]:
        with self._lock:
            bucket = self.captures.get(resolver_id)
            if bucket is None:
                return None
            # 整份快照：观测 dict 均为 JSON 标量，逐份拷贝后可在锁外供溯源使用，
            # 与并发上传互不影响（每次溯源使用提交前或提交后的一整份摘要）。
            return {"resolver_id": resolver_id, "resolver_name": bucket["name"],
                    "count": len(bucket["observations"]),
                    "observations": [dict(o) for o in bucket["observations"]]}

    def list_resolvers(self) -> list[dict[str, Any]]:
        with self._lock:
            out = []
            for rid, bucket in sorted(self.captures.items()):
                obs = bucket["observations"]
                out.append({
                    "resolver_id": rid,
                    "resolver_name": bucket.get("name", rid),
                    "observation_count": len(obs),
                    "first_at": obs[0]["ts"] if obs else None,
                    "last_at": obs[-1]["ts"] if obs else None,
                })
            return out

    # ------------------------------------------------------------------ report sets
    def current_report_set(self) -> ReportSet:
        with self._lock:
            instances = {k: dict(v) for k, v in self.instances.items()}
            records = [dict(r) for r in self.records.values()]
            digest = hashlib.sha256(
                json.dumps({"i": instances, "r": records}, ensure_ascii=False, sort_keys=True).encode("utf-8")
            ).hexdigest()[:12]
            rs_id = f"rs-{digest}"
            if rs_id not in self.snapshots:
                self.snapshots[rs_id] = ReportSet(id=rs_id, instances=instances, records=records)
            return self.snapshots[rs_id]

    def get_report_set(self, rs_id: str) -> Optional[ReportSet]:
        with self._lock:
            return self.snapshots.get(rs_id)

    def inline_report_set(self, instances: list[InstanceIn], versions: list[VersionIn]) -> ReportSet:
        inst_map = {i.instance_id: canonical_instance(i) for i in instances}
        records = []
        for v in versions:
            records.append(canonical_record(v, instance_name=inst_map.get(v.instance_id, {}).get("name")))
        digest = hashlib.sha256(
            json.dumps({"i": [i.model_dump(mode="json") for i in instances],
                        "r": [{k: r[k] for k in ("instance_id", "version_id", "qname", "qtype", "value", "ttl",
                                                 "valid_from", "valid_to", "vf_epoch", "vt_epoch")} for r in records]},
                       ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
        ).hexdigest()[:12]
        return ReportSet(id=f"rs-inline-{digest}", instances=inst_map, records=records, inline=True)

    def save_report(self, report: dict[str, Any]) -> None:
        """保存排查报告。

        报告先进入内存（``GET /investigations/{id}`` 立即可取回）；持久化失败
        （如写盘故障窗口）只记一条内存审计，不向调用方抛错——值班场景要求
        “写盘失败时查询和溯源继续使用此前摘要”，溯源结果本身不应因报告落盘
        失败而 500。后续任意一次成功写盘会把内存中的报告一并原子落盘。
        """
        with self._lock:
            self.reports[report["investigation_id"]] = report
            try:
                self._persist_locked()
            except OSError as exc:
                self._log("investigation.save", None, False,
                          f"报告 {report['investigation_id']} 已生成并保留在内存，"
                          f"但状态落盘失败（{type(exc).__name__}: {exc}）；"
                          f"待后续写盘成功时一并持久化",
                          code="REPORT_PERSIST_FAILED")

    def get_report(self, investigation_id: str) -> Optional[dict[str, Any]]:
        with self._lock:
            return self.reports.get(investigation_id)

    def list_reports(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._lock:
            return [
                {"investigation_id": r["investigation_id"], "report_set_id": r["report_set_id"],
                 "title": r.get("title"), "resolver_id": r.get("resolver_id"),
                 "created_at": r["created_at"], "summary": r["summary"]}
                for r in sorted(self.reports.values(), key=lambda x: x["created_at"], reverse=True)[:limit]
            ]

    # ------------------------------------------------------------------ demo reset
    def reset_with_seed(self, seed: "SeedBundle") -> None:  # noqa: F821
        with self._lock:
            self.instances.clear()
            self.records.clear()
            self.revisions.clear()
            self.audit.clear()
            self.captures.clear()
            self.reports.clear()
            self.snapshots.clear()
            for inst in seed.instances:
                self.instances[inst.instance_id] = canonical_instance(inst)
            for v in seed.versions:
                vid = v.version_id or f"vid-{uuid.uuid4().hex[:8]}"
                v.version_id = vid
                rec = canonical_record(v, instance_name=self.instances[v.instance_id]["name"])
                self.records[(v.instance_id, vid)] = rec
            for rid, (name, obs) in seed.captures.items():
                self.captures[rid] = {"name": name, "observations": [canonical_observation(o) for o in obs]}
            self._log("admin.seed", None, True, f"载入演示场景：{len(self.instances)} 实例 / "
                                                f"{len(self.records)} 版本 / {sum(len(b['observations']) for b in self.captures.values())} 观测")
            self._persist_locked()


def _obs_fingerprint(obs: dict[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps({k: obs.get(k) for k in ("ts", "qname", "qtype", "value", "ttl_remaining")},
                   sort_keys=True, ensure_ascii=False).encode("utf-8")
    ).hexdigest()


def _obs_brief(obs: dict[str, Any]) -> str:
    return (f"ts={obs.get('ts')} {obs.get('qname')} {obs.get('qtype')} "
            f"value={obs.get('value')} ttl_remaining={obs.get('ttl_remaining')}")


def _capture_id_conflict(oid: str, left: dict[str, Any], right: dict[str, Any], scope: str) -> StoreError:
    return StoreError(
        "CAPTURE_ID_CONFLICT",
        f"observation_id {oid!r} {scope}但内容不同：[{_obs_brief(left)}] vs "
        f"[{_obs_brief(right)}]；同号异内容会导致批查/溯源误报冲突，"
        f"整批退回，该解析器此前的名称与摘要保持不变",
        409,
    )


def _reconcile_capture_observations(
    existing: list[dict[str, Any]],
    incoming: list[dict[str, Any]],
    mode: str,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """按 observation_id 核对并合并抓包观测（纯函数，不触碰 Store 状态）。

    返回 ``(提交后的完整有序前列表, 计数)``；任何同号异内容都抛
    :class:`StoreError`，由调用方保证整批不生效。

    - ``replace``：只核对本批内部同号；同号同内容折叠为一条，同号异内容冲突。
      旧摘要不参与核对，结果即本批去重后的全部观测。
    - ``append``：先与该解析器已有同号记录核对，再核对本批内部；
      同号同内容只保留一条（已有记录优先，不重复写入），同号异内容冲突。
    """
    stats = {"deduped": 0, "added": 0, "idempotent": 0}

    if mode == "replace":
        merged: list[dict[str, Any]] = []
        by_id: dict[str, dict[str, Any]] = {}
        for obs in incoming:
            oid = obs["observation_id"]
            prior = by_id.get(oid)
            if prior is not None:
                if _obs_fingerprint(prior) != _obs_fingerprint(obs):
                    raise _capture_id_conflict(oid, prior, obs, "在本批内重复出现")
                stats["deduped"] += 1  # 批内同号同内容：折叠
                continue
            by_id[oid] = obs
            merged.append(obs)
        stats["added"] = len(merged)
        return merged, stats

    # append：已有记录原样作为合并基底（不修改这些 dict）
    existing_by_id: dict[str, dict[str, Any]] = {o["observation_id"]: o for o in existing}
    merged = list(existing)
    batch_by_id: dict[str, dict[str, Any]] = {}
    for obs in incoming:
        oid = obs["observation_id"]
        old = existing_by_id.get(oid)
        if old is not None:
            # 与该解析器已有同号记录核对（无论本批内是否也重号）
            if _obs_fingerprint(old) != _obs_fingerprint(obs):
                raise _capture_id_conflict(oid, old, obs, "与该解析器已有记录同号")
            stats["idempotent"] += 1
            stats["deduped"] += 1
            continue
        earlier = batch_by_id.get(oid)
        if earlier is not None:
            # 本批内部重号（且该 ID 不在已有摘要中）
            if _obs_fingerprint(earlier) != _obs_fingerprint(obs):
                raise _capture_id_conflict(oid, earlier, obs, "在本批内重复出现")
            stats["deduped"] += 1
            continue
        batch_by_id[oid] = obs
        merged.append(obs)
        stats["added"] += 1
    return merged, stats
