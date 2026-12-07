"""配件领退交接与工单结清对账领域。

业务主线（同一「领件号」贯穿库房与维保计划）：

1. 维保工单按领件号签出某一规格配件（领 3 只、耗 2 只，第三只待退）；
2. 库房对退回实物做「实物回执/确收」——同一回执只入库一次，按签出时快照的
   配件名称+规格型号精确匹配，同名异规格不得顶替；
3. 班长未拿到回执时可从原工单发起「代管交接」，系统给出有效代管凭据；
   实物未到库时必须明确保管人，代管数量绝不计入可领库存；
4. 班长凭有效代管凭据结清原工单，欠件数归零；
5. 库房随后仍可按原领件号/原回执核销；
6. 服务恢复后三类报文（实物回执、代管申请、结清请求）按原业务号重送，
   全部幂等返回原记录，不产生第二次入库或重复结清；
7. 另一工单凭同一精确规格再领时，可领量只包含库房确收入库的数量；
8. 原工单签交表始终按签出时登记的名称/规格依据导出，可逐环回查。

持久化使用独立 sqlite（PART_HANDOVER_DB 可覆盖路径），每个写操作在
BEGIN IMMEDIATE 事务内完成；对旧 ``part`` 模块库存的回写与审计为
尽力而为，不影响本领域事务。
"""
from __future__ import annotations

import csv
import io
import os
import re
import sqlite3
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote
from uuid import uuid4

from fastapi import APIRouter, Body, HTTPException, Request
from fastapi.responses import Response

router = APIRouter(tags=["配件交接对账"])

# ---------------------------------------------------------------------------
# 通用小工具
# ---------------------------------------------------------------------------


def now_text() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def new_biz(prefix: str) -> str:
    return f"{prefix}-{datetime.now().strftime('%Y%m%d%H%M%S')}-{uuid4().hex[:6].upper()}"


def pick(body: Any, *keys: str, default: Any = None) -> Any:
    """从请求 dict 中按中英文别名取第一个非空值（大小写/空白不敏感）。"""
    if not isinstance(body, dict):
        return default
    for key in keys:
        if key in body and body[key] not in (None, ""):
            return body[key]
    folded = {str(k).strip().casefold(): v for k, v in body.items()}
    for key in keys:
        value = folded.get(str(key).strip().casefold())
        if value not in (None, ""):
            return value
    return default


def qpick(request: Request, *keys: str, default: str | None = None) -> str | None:
    params = request.query_params
    for key in keys:
        if key in params and params[key].strip():
            return params[key].strip()
    folded = {k.strip().casefold(): v for k, v in params.items()}
    for key in keys:
        value = folded.get(str(key).strip().casefold())
        if value and value.strip():
            return value.strip()
    return default


def to_int(value: Any, default: int = 0) -> int:
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (int, float)):
        return int(value)
    match = re.search(r"-?\d+", str(value).replace(",", ""))
    return int(match.group()) if match else default


def norm_identity(value: Any) -> str:
    """配件身份归一化：去所有空白并忽略大小写，仅用于精确匹配。"""
    return re.sub(r"\s+", "", str(value or "")).casefold()


def csv_safe(value: Any) -> str:
    text = "" if value is None else str(value)
    if text[:1] in ("=", "+", "-", "@"):
        return "'" + text
    return text


# ---------------------------------------------------------------------------
# 持久化
# ---------------------------------------------------------------------------

SCHEMA = """
CREATE TABLE IF NOT EXISTS ph_parts (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    spec TEXT NOT NULL,
    name_key TEXT NOT NULL,
    spec_key TEXT NOT NULL,
    model TEXT DEFAULT '',
    stock_qty INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    UNIQUE(name_key, spec_key)
);
CREATE TABLE IF NOT EXISTS ph_requisitions (
    id INTEGER PRIMARY KEY,
    requisition_no TEXT UNIQUE NOT NULL,
    work_order_no TEXT NOT NULL,
    plan_no TEXT DEFAULT '',
    part_name TEXT NOT NULL,
    part_spec TEXT NOT NULL,
    part_model TEXT DEFAULT '',
    name_key TEXT NOT NULL,
    spec_key TEXT NOT NULL,
    basis_json TEXT DEFAULT '{}',
    issued_qty INTEGER NOT NULL,
    consumed_qty INTEGER NOT NULL DEFAULT 0,
    leader TEXT NOT NULL,
    issued_at TEXT DEFAULT '',
    status TEXT NOT NULL DEFAULT '已签出',
    settled INTEGER NOT NULL DEFAULT 0,
    settle_no TEXT DEFAULT '',
    settled_at TEXT DEFAULT '',
    writeoff_no TEXT DEFAULT '',
    writeoff_at TEXT DEFAULT '',
    writeoff_by TEXT DEFAULT '',
    payload_json TEXT DEFAULT '{}',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS ph_events (
    id INTEGER PRIMARY KEY,
    requisition_no TEXT NOT NULL,
    seq INTEGER NOT NULL,
    kind TEXT NOT NULL,
    kind_label TEXT NOT NULL,
    biz_no TEXT DEFAULT '',
    qty INTEGER NOT NULL DEFAULT 0,
    actor TEXT DEFAULT '',
    occurred_at TEXT DEFAULT '',
    detail_json TEXT DEFAULT '{}',
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS ph_receipts (
    id INTEGER PRIMARY KEY,
    receipt_no TEXT UNIQUE NOT NULL,
    requisition_no TEXT NOT NULL,
    qty INTEGER NOT NULL,
    warehouse TEXT DEFAULT '',
    signed_by TEXT DEFAULT '',
    signed_at TEXT DEFAULT '',
    evidence TEXT DEFAULT '',
    part_name TEXT DEFAULT '',
    part_spec TEXT DEFAULT '',
    stock_in_qty INTEGER NOT NULL DEFAULT 0,
    payload_json TEXT DEFAULT '{}',
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS ph_custodies (
    id INTEGER PRIMARY KEY,
    custody_no TEXT UNIQUE NOT NULL,
    credential_token TEXT NOT NULL,
    requisition_no TEXT NOT NULL,
    qty INTEGER NOT NULL,
    custodian TEXT NOT NULL,
    location TEXT DEFAULT '',
    reason TEXT DEFAULT '',
    mode TEXT DEFAULT '',
    receipt_no TEXT DEFAULT '',
    valid INTEGER NOT NULL DEFAULT 1,
    issued_at TEXT DEFAULT '',
    payload_json TEXT DEFAULT '{}',
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS ph_settlements (
    id INTEGER PRIMARY KEY,
    settle_no TEXT UNIQUE NOT NULL,
    requisition_no TEXT NOT NULL,
    custody_no TEXT NOT NULL,
    credential_token TEXT DEFAULT '',
    settled_by TEXT DEFAULT '',
    remark TEXT DEFAULT '',
    settled_at TEXT DEFAULT '',
    payload_json TEXT DEFAULT '{}',
    created_at REAL NOT NULL,
    UNIQUE(requisition_no)
);
CREATE TABLE IF NOT EXISTS ph_writeoffs (
    id INTEGER PRIMARY KEY,
    writeoff_no TEXT UNIQUE NOT NULL,
    requisition_no TEXT NOT NULL,
    receipt_no TEXT DEFAULT '',
    writeoff_by TEXT DEFAULT '',
    remark TEXT DEFAULT '',
    writeoff_at TEXT DEFAULT '',
    payload_json TEXT DEFAULT '{}',
    created_at REAL NOT NULL,
    UNIQUE(requisition_no)
);
"""


@contextmanager
def database():
    path = Path(os.environ.get("PART_HANDOVER_DB", "runtime/part_handover.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.executescript(SCHEMA)
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def row_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
    return dict(row) if row is not None else None


def find_requisition(conn: sqlite3.Connection, ref: str) -> dict[str, Any] | None:
    """按领件号或工单号定位原工单领件记录（领件号是主关联键）。"""
    if not ref:
        return None
    row = conn.execute(
        "SELECT * FROM ph_requisitions WHERE requisition_no=? OR work_order_no=?",
        (ref, ref),
    ).fetchone()
    return dict(row) if row else None


def find_part(conn: sqlite3.Connection, name: str, spec: str) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT * FROM ph_parts WHERE name_key=? AND spec_key=?",
        (norm_identity(name), norm_identity(spec)),
    ).fetchone()
    return dict(row) if row else None


def add_event(
    conn: sqlite3.Connection,
    requisition_no: str,
    kind: str,
    kind_label: str,
    *,
    biz_no: str = "",
    qty: int = 0,
    actor: str = "",
    occurred_at: str = "",
    detail: dict[str, Any] | None = None,
) -> None:
    seq_row = conn.execute(
        "SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq FROM ph_events WHERE requisition_no=?",
        (requisition_no,),
    ).fetchone()
    conn.execute(
        "INSERT INTO ph_events(requisition_no,seq,kind,kind_label,biz_no,qty,actor,"
        "occurred_at,detail_json,created_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
        (
            requisition_no,
            seq_row["next_seq"],
            kind,
            kind_label,
            biz_no,
            qty,
            actor,
            occurred_at or now_text(),
            __import__("json").dumps(detail or {}, ensure_ascii=False),
            time.time(),
        ),
    )


# ---------------------------------------------------------------------------
# 与既有「配件记录」模块的库存回写 / 审计（尽力而为）
# ---------------------------------------------------------------------------


def lookup_central_stock(name: str, spec: str) -> int | None:
    """从既有 part 模块按签出时同名称同规格读取账面库存作为初始可领量。"""
    try:
        from app.store import store

        for row in store.rows("part"):
            if norm_identity(row.get("配件名称")) == norm_identity(name) and (
                norm_identity(row.get("规格型号")) == norm_identity(spec)
            ):
                return to_int(row.get("现有数量"), None) if str(
                    row.get("现有数量") or ""
                ).strip() else None
    except Exception:
        return None
    return None


def sync_central_stock(name: str, spec: str, available: int) -> None:
    """把对账域的精确规格可领量回写到配件记录，保持库存导出一致。"""
    try:
        from app.store import store

        with store.edit("part"):
            rows = store.rows("part")
            for row in rows:
                if norm_identity(row.get("配件名称")) == norm_identity(name) and (
                    norm_identity(row.get("规格型号")) == norm_identity(spec)
                ):
                    row["现有数量"] = str(int(available))
                    return
    except Exception:
        pass


def write_audit(action_type: str, target: str, detail: str, actor: str = "系统") -> None:
    try:
        from app.store import store

        with store.edit("audit"):
            rows = store.rows("audit")
            next_id = max((int(r.get("id", 0)) for r in rows), default=0) + 1
            rows.append(
                {
                    "id": next_id,
                    "status": "已确认",
                    "pending": False,
                    "abnormal": False,
                    "操作时间": now_text(),
                    "操作端": "配件交接对账",
                    "操作类型": action_type,
                    "操作对象": target,
                    "详情": detail,
                    "操作人": actor or "系统",
                    "结果": "成功",
                }
            )
    except Exception:
        pass


def central_part_rows() -> list[dict[str, Any]]:
    """读取既有「配件记录」模块的全部档案（对账域之外的库存主数据）。"""
    try:
        from app.store import store

        return list(store.rows("part"))
    except Exception:
        return []


def central_part_view(row: dict[str, Any]) -> dict[str, Any]:
    available = to_int(row.get("现有数量"), 0)
    name = str(row.get("配件名称", ""))
    spec = str(row.get("规格型号", ""))
    model = str(row.get("适用机型", ""))
    return {
        "id": row.get("id"),
        "配件名称": name, "name": name,
        "规格型号": spec, "spec": spec,
        "适用机型": model, "model": model,
        "可领量": available, "available_qty": available, "available": available,
        "代管量": 0, "custody_qty": 0,
        "exact_spec_match": True, "source": "part",
    }


def same_name_other_specs(conn: sqlite3.Connection, name: str, spec: str) -> list[dict[str, Any]]:
    """同名异规格兄弟件：对账域台账与既有配件记录合并去重，绝不能顶替本次实物。"""
    target_nk, target_sk = norm_identity(name), norm_identity(spec)
    seen: set[tuple[str, str]] = {(target_nk, target_sk)}
    siblings: list[dict[str, Any]] = []
    for r in conn.execute(
        "SELECT * FROM ph_parts WHERE name_key=? ORDER BY id", (target_nk,)
    ).fetchall():
        rd = dict(r)
        key = (rd["name_key"], rd["spec_key"])
        if key in seen:
            continue
        seen.add(key)
        siblings.append(part_view(conn, rd))
    for crow in central_part_rows():
        cname = str(crow.get("配件名称", ""))
        cspec = str(crow.get("规格型号", ""))
        if norm_identity(cname) != target_nk or not cspec:
            continue
        key = (target_nk, norm_identity(cspec))
        if key in seen:
            continue
        seen.add(key)
        siblings.append(central_part_view(crow))
    return siblings


# ---------------------------------------------------------------------------
# 视图组装
# ---------------------------------------------------------------------------


def part_view(conn: sqlite3.Connection, part: dict[str, Any]) -> dict[str, Any]:
    # 实际仍在保管人处、尚未被库房确收覆盖的代管量；已确收入库的部分不再计为在途代管。
    custody_row = conn.execute(
        """
        SELECT COALESCE(SUM(
            CASE WHEN c.qty > COALESCE(rcv.received_qty, 0)
                 THEN c.qty - COALESCE(rcv.received_qty, 0) ELSE 0 END
        ), 0) AS held
        FROM ph_custodies c
        JOIN ph_requisitions r ON r.requisition_no = c.requisition_no
        LEFT JOIN (
            SELECT requisition_no, SUM(qty) AS received_qty
            FROM ph_receipts GROUP BY requisition_no
        ) rcv ON rcv.requisition_no = c.requisition_no
        WHERE r.name_key = ? AND r.spec_key = ? AND c.valid = 1
        """,
        (part["name_key"], part["spec_key"]),
    ).fetchone()
    available = int(part["stock_qty"])
    held = int(custody_row["held"])
    return {
        "id": part["id"],
        "配件名称": part["name"],
        "name": part["name"],
        "规格型号": part["spec"],
        "spec": part["spec"],
        "适用机型": part["model"],
        "model": part["model"],
        "可领量": available,
        "available_qty": available,
        "available": available,
        "代管量": int(custody_row["held"]),
        "custody_qty": int(custody_row["held"]),
        "exact_spec_match": True,
        "updated_at": part["updated_at"],
    }


def requisition_view(conn: sqlite3.Connection, req: dict[str, Any]) -> dict[str, Any]:
    req_no = req["requisition_no"]
    receipts = [dict(r) for r in conn.execute(
        "SELECT * FROM ph_receipts WHERE requisition_no=? ORDER BY id", (req_no,)
    ).fetchall()]
    custodies = [dict(r) for r in conn.execute(
        "SELECT * FROM ph_custodies WHERE requisition_no=? ORDER BY id", (req_no,)
    ).fetchall()]
    settlements = [dict(r) for r in conn.execute(
        "SELECT * FROM ph_settlements WHERE requisition_no=? ORDER BY id", (req_no,)
    ).fetchall()]
    writeoffs = [dict(r) for r in conn.execute(
        "SELECT * FROM ph_writeoffs WHERE requisition_no=? ORDER BY id", (req_no,)
    ).fetchall()]
    events = [dict(r) for r in conn.execute(
        "SELECT * FROM ph_events WHERE requisition_no=? ORDER BY seq", (req_no,)
    ).fetchall()]

    issued = int(req["issued_qty"])
    consumed = int(req["consumed_qty"])
    received = sum(int(r["qty"]) for r in receipts)
    stocked = sum(int(r["stock_in_qty"]) for r in receipts)
    custody_qty = sum(int(c["qty"]) for c in custodies if c["valid"])
    returnable = max(0, issued - consumed)
    returned = min(returnable, max(received, custody_qty))
    owed = max(0, issued - consumed - returned)
    pending_receipt = max(0, returnable - received)
    custody_not_received = max(0, custody_qty - received)
    latest_custody = custodies[-1] if custodies else None
    latest_receipt = receipts[-1] if receipts else None
    latest_settle = settlements[-1] if settlements else None
    latest_writeoff = writeoffs[-1] if writeoffs else None
    # 签交表优先展示结清时实际核验使用的那张代管凭据，而非最新登记记录
    settle_custody_no = latest_settle["custody_no"] if latest_settle else ""
    linked_custody = next(
        (c for c in custodies if c["custody_no"] == settle_custody_no), None
    )
    preferred_custody = linked_custody or latest_custody

    basis = {
        "配件名称": req["part_name"],
        "规格型号": req["part_spec"],
        "适用机型": req["part_model"],
        "name_key": req["name_key"],
        "spec_key": req["spec_key"],
        "basis": "签出时登记依据（快照，后续配件档案改名/改规格不影响本单回查）",
        "签出时间": req["issued_at"],
        "签出人": req["leader"],
    }
    view: dict[str, Any] = {
        "id": req["id"],
        "领件号": req_no,
        "requisition_no": req_no,
        "工单号": req["work_order_no"],
        "work_order_no": req["work_order_no"],
        "维保计划编号": req["plan_no"],
        "plan_no": req["plan_no"],
        "配件名称": req["part_name"],
        "name": req["part_name"],
        "规格型号": req["part_spec"],
        "spec": req["part_spec"],
        "适用机型": req["part_model"],
        "model": req["part_model"],
        "签出依据": basis,
        "checkout_basis": basis,
        "领件数量": issued,
        "issued_qty": issued,
        "消耗数量": consumed,
        "consumed_qty": consumed,
        "退回数量": returned,
        "returned_qty": returned,
        "库房确收数量": received,
        "received_qty": received,
        "已入库数量": stocked,
        "stocked_qty": stocked,
        "入库次数": len(receipts),
        "stock_in_count": len(receipts),
        "代管数量": custody_qty,
        "custody_qty": custody_qty,
        "代管凭据数": len(custodies),
        "custody_count": len(custodies),
        "欠件数": owed,
        "owed_qty": owed,
        "shortage_qty": owed,
        "待收货数量": pending_receipt,
        "pending_receipt_qty": pending_receipt,
        "未到库代管数量": custody_not_received,
        "custody_not_received_qty": custody_not_received,
        "当时责任人": req["leader"],
        "responsible_person": req["leader"],
        "班长": req["leader"],
        "leader": req["leader"],
        "签出时间": req["issued_at"],
        "issued_at": req["issued_at"],
        "工单状态": req["status"],
        "status": req["status"],
        "已结清": bool(req["settled"]),
        "settled": bool(req["settled"]),
        "结清编号": req["settle_no"] or (latest_settle["settle_no"] if latest_settle else ""),
        "settle_no": req["settle_no"] or (latest_settle["settle_no"] if latest_settle else ""),
        "结清时间": req["settled_at"] or (latest_settle["settled_at"] if latest_settle else ""),
        "核销编号": req["writeoff_no"] or (latest_writeoff["writeoff_no"] if latest_writeoff else ""),
        "writeoff_no": req["writeoff_no"] or (latest_writeoff["writeoff_no"] if latest_writeoff else ""),
        "核销时间": req["writeoff_at"] or (latest_writeoff["writeoff_at"] if latest_writeoff else ""),
        "核销人": req["writeoff_by"] or (latest_writeoff["writeoff_by"] if latest_writeoff else ""),
        "核销状态": "已核销" if req["writeoff_no"] else "未核销",
        "writeoff_status": "已核销" if req["writeoff_no"] else "未核销",
        "确收状态": "已确收" if receipts else ("代管中（实物未到库）" if custodies else "待交接"),
        "receipt_status": "已确收" if receipts else ("代管中" if custodies else "待交接"),
        "receipts": [_receipt_view(r) for r in receipts],
        "实物回执": [_receipt_view(r) for r in receipts],
        "custodies": [_custody_view(c) for c in custodies],
        "代管记录": [_custody_view(c) for c in custodies],
        "settlements": [_settlement_view(s) for s in settlements],
        "结清记录": [_settlement_view(s) for s in settlements],
        "writeoffs": [_writeoff_view(w) for w in writeoffs],
        "核销记录": [_writeoff_view(w) for w in writeoffs],
        "events": [_event_view(e) for e in events],
        "流转记录": [_event_view(e) for e in events],
    }
    if preferred_custody:
        view["有效代管凭据"] = _custody_view(preferred_custody)
        view["valid_custody"] = _custody_view(preferred_custody)
    if latest_receipt:
        view["最新实物回执"] = _receipt_view(latest_receipt)
    return view


def _receipt_view(r: dict[str, Any]) -> dict[str, Any]:
    return {
        "回执编号": r["receipt_no"], "receipt_no": r["receipt_no"],
        "领件号": r["requisition_no"], "requisition_no": r["requisition_no"],
        "签收数量": r["qty"], "qty": r["qty"],
        "库房": r["warehouse"], "warehouse": r["warehouse"],
        "签收人": r["signed_by"], "signed_by": r["signed_by"],
        "签收时间": r["signed_at"], "signed_at": r["signed_at"],
        "签收凭证": r["evidence"], "evidence": r["evidence"],
        "回执配件名称": r["part_name"], "回执规格型号": r["part_spec"],
        "入库数量": r["stock_in_qty"], "stock_in_qty": r["stock_in_qty"],
        "已入库": bool(r["stock_in_qty"]), "stocked": bool(r["stock_in_qty"]),
        "状态": "已签收已入库",
    }


def _custody_view(c: dict[str, Any]) -> dict[str, Any]:
    return {
        "代管凭据号": c["custody_no"], "custody_no": c["custody_no"],
        "credential_no": c["custody_no"],
        "凭据令牌": c["credential_token"], "credential_token": c["credential_token"],
        "token": c["credential_token"],
        "领件号": c["requisition_no"], "requisition_no": c["requisition_no"],
        "代管数量": c["qty"], "qty": c["qty"],
        "保管人": c["custodian"], "custodian": c["custodian"],
        "保管地点": c["location"], "location": c["location"],
        "代管原因": c["reason"], "reason": c["reason"],
        "交接情形": c["mode"], "mode": c["mode"],
        "关联回执编号": c["receipt_no"], "receipt_no": c["receipt_no"],
        "凭据有效": bool(c["valid"]), "valid": bool(c["valid"]),
        "签发时间": c["issued_at"], "issued_at": c["issued_at"],
        "状态": "有效代管凭据",
    }


def _settlement_view(s: dict[str, Any]) -> dict[str, Any]:
    return {
        "结清编号": s["settle_no"], "settle_no": s["settle_no"],
        "领件号": s["requisition_no"], "requisition_no": s["requisition_no"],
        "代管凭据号": s["custody_no"], "custody_no": s["custody_no"],
        "凭据令牌": s["credential_token"], "credential_token": s["credential_token"],
        "结清人": s["settled_by"], "settled_by": s["settled_by"],
        "结清时间": s["settled_at"], "settled_at": s["settled_at"],
        "备注": s["remark"], "remark": s["remark"],
        "工单状态": "已结清", "status": "已结清",
    }


def _writeoff_view(w: dict[str, Any]) -> dict[str, Any]:
    return {
        "核销编号": w["writeoff_no"], "writeoff_no": w["writeoff_no"],
        "领件号": w["requisition_no"], "requisition_no": w["requisition_no"],
        "回执编号": w["receipt_no"], "receipt_no": w["receipt_no"],
        "核销人": w["writeoff_by"], "writeoff_by": w["writeoff_by"],
        "核销时间": w["writeoff_at"], "writeoff_at": w["writeoff_at"],
        "备注": w["remark"], "remark": w["remark"],
        "状态": "已核销",
    }


def _event_view(e: dict[str, Any]) -> dict[str, Any]:
    import json

    return {
        "序号": e["seq"], "seq": e["seq"],
        "环节": e["kind_label"], "kind": e["kind"], "kind_label": e["kind_label"],
        "业务编号": e["biz_no"], "biz_no": e["biz_no"],
        "数量": e["qty"], "qty": e["qty"],
        "经办人": e["actor"], "actor": e["actor"],
        "时间": e["occurred_at"], "occurred_at": e["occurred_at"],
        "详情": json.loads(e["detail_json"] or "{}"),
    }


# ---------------------------------------------------------------------------
# 领域动作
# ---------------------------------------------------------------------------


def ensure_part_row(
    conn: sqlite3.Connection,
    name: str,
    spec: str,
    model: str = "",
    initial_stock: int | None = None,
) -> dict[str, Any]:
    part = find_part(conn, name, spec)
    now = time.time()
    if part is None:
        if initial_stock is None:
            central = lookup_central_stock(name, spec)
            initial_stock = central if central is not None else 0
        conn.execute(
            "INSERT INTO ph_parts(name,spec,name_key,spec_key,model,stock_qty,"
            "created_at,updated_at) VALUES (?,?,?,?,?,?,?,?)",
            (name.strip(), spec.strip(), norm_identity(name), norm_identity(spec),
             model.strip(), int(initial_stock), now, now),
        )
        part = find_part(conn, name, spec)
    elif model and not part["model"]:
        conn.execute("UPDATE ph_parts SET model=?, updated_at=? WHERE id=?",
                     (model.strip(), now, part["id"]))
        part = find_part(conn, name, spec)
    return part  # type: ignore[return-value]


def register_part(body: dict[str, Any]) -> dict[str, Any]:
    name = str(pick(body, "name", "配件名称", "part_name", default="") or "").strip()
    spec = str(pick(body, "spec", "规格型号", "规格", "spec_model", default="") or "").strip()
    if not name or not spec:
        raise HTTPException(400, detail={"ok": False, "code": "MISSING_IDENTITY",
                                         "message": "登记配件必须提供配件名称与规格型号"})
    model = str(pick(body, "model", "适用机型", "机型", "machine_model", default="") or "")
    stock_hint = pick(body, "stock", "stock_qty", "现有数量", "可领量", "initial_stock",
                      "初始库存", default=None)
    initial = to_int(stock_hint, 0) if stock_hint not in (None, "") else None
    with database() as conn:
        part = ensure_part_row(conn, name, spec, model, initial)
        # 显式给出库存且要求覆盖时，按登记值设置（用于建档/盘点）
        if stock_hint not in (None, "") and pick(
            body, "overwrite", "set_stock", "覆盖库存", default=False
        ):
            conn.execute("UPDATE ph_parts SET stock_qty=?, updated_at=? WHERE id=?",
                         (to_int(stock_hint), time.time(), part["id"]))
            part = find_part(conn, name, spec)
        view = part_view(conn, part)
    sync_central_stock(name, spec, view["可领量"])
    write_audit("登记配件库存", f"{name}/{spec}", f"登记精确规格配件，可领量 {view['可领量']}")
    return {"ok": True, "message": f"配件「{name} / {spec}」已登记，当前可领量 {view['可领量']}",
            "replayed": False, "part": view, **view}


def create_requisition(body: dict[str, Any]) -> dict[str, Any]:
    no = str(pick(body, "requisition_no", "领件号", "领件编号", "领件单号",
                  "issue_no", "req_no", "requisition_id", default="") or "").strip()
    work_order = str(pick(body, "work_order_no", "工单号", "工单编号", "维保工单",
                          "work_order", "wo_no", "order_no", default="") or "").strip()
    plan_no = str(pick(body, "plan_no", "维保计划编号", "计划编号", "plan_ref",
                       "维保计划", default="") or "").strip()
    name = str(pick(body, "name", "配件名称", "part_name", default="") or "").strip()
    spec = str(pick(body, "spec", "规格型号", "规格", "spec_model", default="") or "").strip()
    model = str(pick(body, "model", "适用机型", "机型", "machine_model", default="") or "").strip()
    qty = to_int(pick(body, "quantity", "领件数量", "领用数量", "领用量", "数量",
                      "qty", "issue_qty"), 0)
    consumed = to_int(pick(body, "consumed_quantity", "消耗数量", "已耗数量", "耗掉数量",
                           "consumed", "used_qty", "consume_qty"), 0)
    leader = str(pick(body, "leader", "班长", "领件人", "责任人", "负责人",
                      "responsible_person", "operator", default="") or "").strip()
    issued_at = str(pick(body, "issued_at", "签出时间", "领件时间", "出库时间",
                          "issue_time", "created_at", default="") or "").strip() or now_text()
    stock_hint = pick(body, "stock", "stock_qty", "现有数量", "可领量", "initial_stock",
                      default=None)
    if not name or not spec:
        raise HTTPException(400, detail={"ok": False, "code": "MISSING_IDENTITY",
                                         "message": "领件登记必须提供配件名称与规格型号（签出依据）"})
    if qty <= 0:
        raise HTTPException(400, detail={"ok": False, "code": "BAD_QTY",
                                         "message": "领件数量必须为正整数"})
    if consumed > qty:
        raise HTTPException(400, detail={"ok": False, "code": "CONSUME_EXCEED",
                                         "message": f"消耗数量 {consumed} 不能超过领件数量 {qty}"})
    if not work_order:
        work_order = f"WO-{datetime.now().strftime('%Y%m%d%H%M%S')}-{uuid4().hex[:4].upper()}"
    if not no:
        no = new_biz("LJ")

    with database() as conn:
        existing = conn.execute(
            "SELECT * FROM ph_requisitions WHERE requisition_no=?", (no,)
        ).fetchone()
        if existing is not None:
            old = dict(existing)
            same_identity = (
                norm_identity(old["part_name"]) == norm_identity(name)
                and norm_identity(old["part_spec"]) == norm_identity(spec)
                and int(old["issued_qty"]) == qty
            )
            if not same_identity:
                raise HTTPException(409, detail={
                    "ok": False, "code": "REQUISITION_NO_CONFLICT",
                    "message": f"领件号 {no} 已用于另一条领件记录（同名异规格或数量冲突）"})
            view = requisition_view(conn, old)
            return {"ok": True, "message": f"领件号 {no} 已存在，按原记录返回（幂等）",
                    "replayed": True, "requisition": view, **{k: v for k, v in view.items()
                                                               if k in ("领件号", "工单号", "欠件数")}}

        part = ensure_part_row(
            conn, name, spec, model,
            initial_stock=to_int(stock_hint) if stock_hint not in (None, "") else None,
        )
        if int(part["stock_qty"]) < qty:
            raise HTTPException(409, detail={
                "ok": False, "code": "INSUFFICIENT_STOCK",
                "message": f"精确规格「{name} / {spec}」当前可领量 {part['stock_qty']}，"
                           f"本次要领 {qty}；同名异规格库存不能顶替",
                "name": name, "spec": spec, "可领量": int(part["stock_qty"]),
                "requested_qty": qty})

        now = time.time()
        basis = {
            "配件名称": name, "规格型号": spec, "适用机型": model,
            "name_key": norm_identity(name), "spec_key": norm_identity(spec),
            "依据": "签出时配件记录快照，原导出按此回查",
        }
        conn.execute(
            "INSERT INTO ph_requisitions(requisition_no,work_order_no,plan_no,part_name,"
            "part_spec,part_model,name_key,spec_key,basis_json,issued_qty,consumed_qty,"
            "leader,issued_at,status,settled,created_at,updated_at,payload_json) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,0,?,?,?)",
            (no, work_order, plan_no, name, spec, model,
             norm_identity(name), norm_identity(spec),
             __import__("json").dumps(basis, ensure_ascii=False),
             qty, consumed, leader or "未指定责任人", issued_at, "已签出",
             now, now, __import__("json").dumps(body, ensure_ascii=False)),
        )
        # 签出即扣减可领库存（配件离开库房）
        conn.execute("UPDATE ph_parts SET stock_qty=stock_qty-?, updated_at=? WHERE id=?",
                     (qty, now, part["id"]))
        add_event(conn, no, "ISSUE", "工单签出领件", biz_no=no, qty=qty,
                  actor=leader or "班长", occurred_at=issued_at,
                  detail={"工单号": work_order, "维保计划编号": plan_no,
                          "配件名称": name, "规格型号": spec, "签出依据": basis})
        if consumed > 0:
            add_event(conn, no, "CONSUME", "现场消耗", qty=consumed,
                      actor=leader or "维保人员", occurred_at=issued_at,
                      detail={"说明": "维保作业耗掉"})
        req = find_requisition(conn, no)
        view = requisition_view(conn, req)  # type: ignore[arg-type]
        part_after = find_part(conn, name, spec)
        stock = part_view(conn, part_after)  # type: ignore[arg-type]

    sync_central_stock(name, spec, stock["可领量"])
    write_audit("工单领件签出", no,
                f"工单 {work_order} 凭领件号 {no} 签出 {name}/{spec} ×{qty}，"
                f"已耗 {consumed}，责任人 {leader or '未指定'}", leader or "班长")
    return {
        "ok": True,
        "message": f"原工单 {work_order} 已凭领件号 {no} 签出 {name} / {spec} ×{qty}"
                   f"（耗 {consumed}，待退 {qty - consumed}）",
        "replayed": False,
        "requisition": view,
        "stock": stock,
        "领件号": no, "工单号": work_order,
        "可领量": stock["可领量"], "欠件数": view["欠件数"],
        "当时责任人": leader or "未指定责任人",
    }


def record_consumption(body: dict[str, Any]) -> dict[str, Any]:
    ref = str(pick(body, "requisition_no", "领件号", "领件编号", "工单号",
                   "work_order_no", default="") or "").strip()
    qty = to_int(pick(body, "quantity", "消耗数量", "已耗数量", "耗掉数量", "qty"), 0)
    actor = str(pick(body, "operator", "经办人", "班长", "consumed_by", default="") or "")
    if not ref or qty <= 0:
        raise HTTPException(400, detail={"ok": False, "code": "BAD_REQUEST",
                                         "message": "请提供领件号与正整数消耗数量"})
    with database() as conn:
        req = find_requisition(conn, ref)
        if req is None:
            raise HTTPException(404, detail={"ok": False, "code": "REQUISITION_NOT_FOUND",
                                              "message": f"领件号/工单 {ref} 不存在"})
        if int(req["consumed_qty"]) + qty > int(req["issued_qty"]):
            raise HTTPException(409, detail={"ok": False, "code": "CONSUME_EXCEED",
                                              "message": "累计消耗不能超过领件数量"})
        conn.execute("UPDATE ph_requisitions SET consumed_qty=consumed_qty+?, updated_at=? "
                    "WHERE id=?", (qty, time.time(), req["id"]))
        add_event(conn, req["requisition_no"], "CONSUME", "现场消耗", qty=qty,
                  actor=actor or req["leader"],
                  detail={"累计消耗": int(req["consumed_qty"]) + qty})
        view = requisition_view(conn, find_requisition(conn, req["requisition_no"]))  # type: ignore[arg-type]
    write_audit("登记消耗", req["requisition_no"], f"消耗 {qty} 只", actor or req["leader"])
    return {"ok": True, "message": f"已登记消耗 {qty} 只", "replayed": False,
            "requisition": view, "欠件数": view["欠件数"]}


def create_receipt(body: dict[str, Any]) -> dict[str, Any]:
    """实物回执（库房确收）：按回执编号幂等，且同一退回量只入库一次。"""
    no = str(pick(body, "receipt_no", "回执编号", "回执号", "实物回执编号", "签收编号",
                  "receipt_id", "idempotency_key", "request_id", default="") or "").strip()
    ref = str(pick(body, "requisition_no", "领件号", "领件编号", "原领件号",
                   "work_order_no", "工单号", default="") or "").strip()
    qty = to_int(pick(body, "quantity", "签收数量", "实收数量", "退回数量", "回执数量",
                      "qty", "received_qty"), 1)
    warehouse = str(pick(body, "warehouse", "库房", "收货库房", "仓库", default="") or "").strip()
    signed_by = str(pick(body, "signed_by", "签收人", "库房签收人", "库管员", "收货人",
                         default="") or "").strip()
    signed_at = str(pick(body, "signed_at", "签收时间", "收货时间", "回执时间",
                         default="") or "").strip() or now_text()
    evidence = str(pick(body, "evidence", "签收凭证", "回执内容", "实物情况", "备注",
                        "remark", default="") or "").strip()
    recv_name = str(pick(body, "name", "配件名称", "回执配件名称", default="") or "").strip()
    recv_spec = str(pick(body, "spec", "规格型号", "回执规格型号", "规格", default="") or "").strip()
    if not ref:
        raise HTTPException(400, detail={"ok": False, "code": "MISSING_REQUISITION",
                                          "message": "实物回执必须关联原领件号"})
    if qty <= 0:
        raise HTTPException(400, detail={"ok": False, "code": "BAD_QTY", "message": "签收数量必须为正整数"})
    if not no:
        no = new_biz("HS")

    with database() as conn:
        req = find_requisition(conn, ref)
        if req is None:
            raise HTTPException(404, detail={"ok": False, "code": "REQUISITION_NOT_FOUND",
                                              "message": f"原领件号 {ref} 不存在，无法办理实物回执"})
        dup = conn.execute("SELECT * FROM ph_receipts WHERE receipt_no=?", (no,)).fetchone()
        if dup is not None:
            old = dict(dup)
            if old["requisition_no"] != req["requisition_no"] or int(old["qty"]) != qty:
                raise HTTPException(409, detail={"ok": False, "code": "RECEIPT_NO_CONFLICT",
                                                 "message": f"回执编号 {no} 已用于另一笔回执"})
            view = requisition_view(conn, req)
            return {"ok": True, "message": f"实物回执 {no} 为重送，返回原签收记录，未重复入库",
                    "replayed": True, "receipt": _receipt_view(old),
                    "实物回执": _receipt_view(old), "requisition": view,
                    "receipt_no": no, "回执编号": no, "可领量": _current_available(conn, req)}

        # 同名异规格不得顶替签出时的实物依据
        if recv_spec and norm_identity(recv_spec) != norm_identity(req["part_spec"]):
            raise HTTPException(409, detail={
                "ok": False, "code": "SPEC_MISMATCH",
                "message": f"回执实物规格「{recv_spec}」与原领件签出依据「{req['part_spec']}」"
                           f"不一致；同名异规格不能顶替这次实物",
                "签出规格": req["part_spec"], "回执规格": recv_spec})
        if recv_name and norm_identity(recv_name) != norm_identity(req["part_name"]):
            raise HTTPException(409, detail={
                "ok": False, "code": "NAME_MISMATCH",
                "message": f"回执实物名称「{recv_name}」与签出依据「{req['part_name']}」不一致"})

        already = conn.execute(
            "SELECT COALESCE(SUM(qty),0) AS s FROM ph_receipts WHERE requisition_no=?",
            (req["requisition_no"],),
        ).fetchone()["s"]
        returnable = max(0, int(req["issued_qty"]) - int(req["consumed_qty"]))
        if int(already) + qty > returnable:
            raise HTTPException(409, detail={
                "ok": False, "code": "RECEIPT_OVER_QTY",
                "message": f"原工单可退回 {returnable} 只，已确收 {already} 只，"
                           f"本次签收 {qty} 只超出可退数量；确收只能入库一次"})

        part = find_part(conn, req["part_name"], req["part_spec"])
        if part is None:  # 理论上签出时已建档
            part = ensure_part_row(conn, req["part_name"], req["part_spec"], req["part_model"])
        # 唯一的入库入口：库房确收 -> 精确规格可领量增加
        conn.execute("UPDATE ph_parts SET stock_qty=stock_qty+?, updated_at=? WHERE id=?",
                     (qty, time.time(), part["id"]))
        conn.execute(
            "INSERT INTO ph_receipts(receipt_no,requisition_no,qty,warehouse,signed_by,"
            "signed_at,evidence,part_name,part_spec,stock_in_qty,payload_json,created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (no, req["requisition_no"], qty, warehouse or "中心库房", signed_by or "库房签收人",
             signed_at, evidence, recv_name or req["part_name"],
             recv_spec or req["part_spec"], qty,
             __import__("json").dumps(body, ensure_ascii=False), time.time()),
        )
        add_event(conn, req["requisition_no"], "RECEIPT", "库房实物确收/回执",
                  biz_no=no, qty=qty, actor=signed_by or "库房", occurred_at=signed_at,
                  detail={"库房": warehouse, "签收人": signed_by, "凭证": evidence,
                          "入库": qty, "规格依据": req["part_spec"]})
        view = requisition_view(conn, find_requisition(conn, req["requisition_no"]))  # type: ignore[arg-type]
        stock = part_view(conn, find_part(conn, req["part_name"], req["part_spec"]))  # type: ignore[arg-type]
        receipt_obj = {
            "receipt_no": no, "requisition_no": req["requisition_no"], "qty": qty,
            "warehouse": warehouse or "中心库房", "signed_by": signed_by or "库房签收人",
            "signed_at": signed_at, "evidence": evidence,
            "part_name": recv_name or req["part_name"],
            "part_spec": recv_spec or req["part_spec"], "stock_in_qty": qty,
        }
        receipt_view = _receipt_view(receipt_obj)

    sync_central_stock(req["part_name"], req["part_spec"], stock["可领量"])
    write_audit("库房实物确收入库", no,
                f"领件号 {req['requisition_no']} 回执 {no} 确收 {qty} 只 "
                f"{req['part_name']}/{req['part_spec']}，入库一次", signed_by or "库房")
    return {
        "ok": True,
        "message": f"库房已签收实物 {qty} 只并按原规格入库一次（回执 {no}）",
        "replayed": False,
        "receipt": receipt_view, "实物回执": receipt_view, "回执": receipt_view,
        "receipt_no": no, "回执编号": no,
        "requisition": view, "stock": stock,
        "可领量": stock["可领量"], "欠件数": view["欠件数"],
    }


def _current_available(conn: sqlite3.Connection, req: dict[str, Any]) -> int:
    part = find_part(conn, req["part_name"], req["part_spec"])
    return int(part["stock_qty"]) if part else 0


def create_custody(body: dict[str, Any]) -> dict[str, Any]:
    """代管申请：登记明确保管人并签发有效代管凭据；不改变可领库存。"""
    no = str(pick(body, "custody_no", "代管编号", "代管凭据号", "凭据编号", "代管单号",
                  "credential_no", "custody_id", "idempotency_key", "request_id",
                  default="") or "").strip()
    ref = str(pick(body, "requisition_no", "领件号", "领件编号", "原领件号",
                   "work_order_no", "工单号", default="") or "").strip()
    qty = to_int(pick(body, "quantity", "代管数量", "保管数量", "交接数量", "qty"), 1)
    custodian = str(pick(body, "custodian", "保管人", " custodian", "keeper", "保管责任人",
                         "代管人", default="") or "").strip()
    location = str(pick(body, "location", "保管地点", "存放地点", "存放位置", "位置",
                        "vehicle", "车辆", default="") or "").strip()
    reason = str(pick(body, "reason", "代管原因", "代管说明", "说明", "备注", "remark",
                      default="") or "").strip()
    issued_at = str(pick(body, "issued_at", "申请时间", "代管时间", "created_at",
                         default="") or "").strip() or now_text()
    if not ref:
        raise HTTPException(400, detail={"ok": False, "code": "MISSING_REQUISITION",
                                         "message": "代管申请必须关联原领件号"})
    if qty <= 0:
        raise HTTPException(400, detail={"ok": False, "code": "BAD_QTY",
                                         "message": "代管数量必须为正整数"})
    if not no:
        no = new_biz("DG")

    with database() as conn:
        req = find_requisition(conn, ref)
        if req is None:
            raise HTTPException(404, detail={"ok": False, "code": "REQUISITION_NOT_FOUND",
                                              "message": f"原领件号 {ref} 不存在，不能发起代管"})
        dup = conn.execute("SELECT * FROM ph_custodies WHERE custody_no=?", (no,)).fetchone()
        if dup is not None:
            old = dict(dup)
            if old["requisition_no"] != req["requisition_no"] or int(old["qty"]) != qty:
                raise HTTPException(409, detail={"ok": False, "code": "CUSTODY_NO_CONFLICT",
                                                 "message": f"代管编号 {no} 已用于另一笔代管申请"})
            view = requisition_view(conn, req)
            cred = _custody_view(old)
            return {"ok": True, "message": f"代管申请 {no} 为重送，返回原代管凭据，库存未变动",
                    "replayed": True, "credential": cred, "代管凭据": cred,
                    "custody": cred, "custody_no": no, "代管凭据号": no,
                    "credential_token": old["credential_token"], "token": old["credential_token"],
                    "requisition": view, "可领量": _current_available(conn, req),
                    "欠件数": view["欠件数"]}

        # 同一原工单的退回件只允许一份有效代管覆盖：换编号重送同一申请时
        # 幂等返回原凭据；数量冲突则拒绝，避免一份实物出现两张代管凭据。
        existing_custody = conn.execute(
            "SELECT * FROM ph_custodies WHERE requisition_no=? AND valid=1 "
            "ORDER BY id LIMIT 1",
            (req["requisition_no"],),
        ).fetchone()
        if existing_custody is not None:
            old_c = dict(existing_custody)
            if int(old_c["qty"]) != qty:
                raise HTTPException(409, detail={
                    "ok": False, "code": "CUSTODY_COVERAGE_CONFLICT",
                    "message": f"原领件号 {req['requisition_no']} 已有代管凭据 "
                               f"{old_c['custody_no']}（{old_c['qty']} 只），"
                               f"新申请数量 {qty} 与之冲突；同一退回实物不得重复代管"})
            view = requisition_view(conn, req)
            cred = _custody_view(old_c)
            return {"ok": True,
                    "message": f"原工单已有有效代管凭据 {old_c['custody_no']}，"
                               f"代管申请按原凭据幂等返回（服务恢复重送）",
                    "replayed": True, "credential": cred, "代管凭据": cred,
                    "custody": cred, "custody_no": old_c["custody_no"],
                    "代管凭据号": old_c["custody_no"],
                    "credential_token": old_c["credential_token"],
                    "token": old_c["credential_token"],
                    "requisition": view, "可领量": _current_available(conn, req),
                    "欠件数": view["欠件数"]}

        # 尚未收货也必须明确谁保管；未显式指定时回落到原工单签出责任人（班长）
        if not custodian:
            custodian = req["leader"]
        if not custodian or custodian == "未指定责任人":
            raise HTTPException(400, detail={"ok": False, "code": "CUSTODIAN_REQUIRED",
                                              "message": "代管交接必须明确保管人（谁保管）"})
        if not location:
            location = "维保班组保管点"

        receipt_row = conn.execute(
            "SELECT * FROM ph_receipts WHERE requisition_no=? ORDER BY id DESC LIMIT 1",
            (req["requisition_no"],),
        ).fetchone()
        if receipt_row is not None:
            mode = "库房已签收实物，班长未取得回执，凭原工单补建代管凭据"
            link_receipt = dict(receipt_row)["receipt_no"]
        else:
            mode = "约好交接但实物尚未到库，由保管人代管（不得计入可领库存）"
            link_receipt = ""

        token = uuid4().hex
        conn.execute(
            "INSERT INTO ph_custodies(custody_no,credential_token,requisition_no,qty,"
            "custodian,location,reason,mode,receipt_no,valid,issued_at,payload_json,"
            "created_at) VALUES (?,?,?,?,?,?,?,?,?,1,?,?,?)",
            (no, token, req["requisition_no"], qty, custodian, location, reason, mode,
             link_receipt, issued_at,
             __import__("json").dumps(body, ensure_ascii=False), time.time()),
        )
        add_event(conn, req["requisition_no"], "CUSTODY", "发起代管交接/签发代管凭据",
                  biz_no=no, qty=qty, actor=custodian, occurred_at=issued_at,
                  detail={"保管人": custodian, "保管地点": location, "情形": mode,
                          "关联回执": link_receipt, "原因": reason})
        view = requisition_view(conn, find_requisition(conn, req["requisition_no"]))  # type: ignore[arg-type]
        available = _current_available(conn, req)
        cred = {
            "代管凭据号": no, "custody_no": no, "credential_no": no,
            "凭据令牌": token, "credential_token": token, "token": token,
            "领件号": req["requisition_no"], "代管数量": qty,
            "保管人": custodian, "custodian": custodian,
            "保管地点": location, "location": location,
            "交接情形": mode, "mode": mode, "关联回执编号": link_receipt,
            "凭据有效": True, "valid": True, "签发时间": issued_at,
        }

    write_audit("代管交接登记", no,
                f"领件号 {req['requisition_no']} 代管 {qty} 只，保管人 {custodian}，"
                f"地点 {location}；{mode}", custodian)
    return {
        "ok": True,
        "message": f"代管申请已受理，有效代管凭据 {no} 已签发（保管人：{custodian}；"
                   f"代管数量不计入可领库存）",
        "replayed": False,
        "credential": cred, "代管凭据": cred, "custody": cred,
        "custody_no": no, "代管凭据号": no,
        "credential_token": token, "token": token,
        "requisition": view,
        "可领量": available,
        "欠件数": view["欠件数"],
    }


def _credential_ref(body: dict[str, Any]) -> tuple[str, str]:
    """从结清请求中解析代管凭据号与令牌，兼容标量别名与嵌套凭据对象。"""
    ref = pick(body, "custody_no", "代管凭据号", "代管凭证号", "代管凭据", "代管编号",
               "凭据号", "凭证号", "credential_no", "custody_id", "custody_ref",
               default="")
    token = pick(body, "credential_token", "凭据令牌", "凭证令牌", "代管令牌", "token",
                 "credentialToken", default="")
    for nested_key in ("credential", "custody", "代管凭据", "代管记录"):
        nested = body.get(nested_key)
        if isinstance(nested, dict):
            if not ref:
                ref = pick(nested, "custody_no", "代管凭据号", "credential_no",
                           "凭据号", default="")
            if not token:
                token = pick(nested, "credential_token", "凭据令牌", "token",
                             default="")
    return str(ref or "").strip(), str(token or "").strip()


def settle_requisition(body: dict[str, Any], path_ref: str | None = None) -> dict[str, Any]:
    """结清请求：必须出示属于本领件号的有效代管凭据；同一工单只结清一次（重送幂等）。"""
    no = str(pick(body, "settle_no", "结清编号", "结清请求号", "结清单号",
                  "settlement_no", "settle_id", "idempotency_key", "request_id",
                  default="") or "").strip()
    ref = str(path_ref or pick(body, "requisition_no", "领件号", "领件编号", "原领件号",
                               "work_order_no", "工单号", default="") or "").strip()
    custody_no, token = _credential_ref(body)
    settled_by = str(pick(body, "settled_by", "结清人", "班长", "经办人", "operator",
                          default="") or "").strip()
    remark = str(pick(body, "remark", "结清说明", "备注", "note", default="") or "").strip()
    settled_at = str(pick(body, "settled_at", "结清时间", default="") or "").strip() or now_text()
    if not ref:
        raise HTTPException(400, detail={"ok": False, "code": "MISSING_REQUISITION",
                                         "message": "结清请求必须关联原领件号"})

    with database() as conn:
        req = find_requisition(conn, ref)
        if req is None:
            raise HTTPException(404, detail={"ok": False, "code": "REQUISITION_NOT_FOUND",
                                              "message": f"原领件号 {ref} 不存在，不能结清"})
        req_no = req["requisition_no"]

        if no:
            dup = conn.execute("SELECT * FROM ph_settlements WHERE settle_no=?", (no,)).fetchone()
            if dup is not None:
                old = dict(dup)
                if old["requisition_no"] != req_no:
                    raise HTTPException(409, detail={"ok": False, "code": "SETTLE_NO_CONFLICT",
                                                     "message": f"结清编号 {no} 已用于另一工单"})
                view = requisition_view(conn, req)
                return {"ok": True, "message": f"结清请求 {no} 为重送，工单早已结清，返回原记录",
                        "replayed": True, "settlement": _settlement_view(old),
                        "结清记录": _settlement_view(old), "settle_no": no, "结清编号": no,
                        "requisition": view, "工单状态": "已结清", "欠件数": view["欠件数"]}

        existing = conn.execute(
            "SELECT * FROM ph_settlements WHERE requisition_no=?", (req_no,)
        ).fetchone()
        if existing is not None:
            old = dict(existing)
            view = requisition_view(conn, req)
            return {"ok": True, "message": f"工单 {req_no} 已凭 {old['custody_no']} 结清，"
                                           f"本次结清请求按原记录幂等返回",
                    "replayed": True, "already_settled": True,
                    "settlement": _settlement_view(old),
                    "结清记录": _settlement_view(old),
                    "settle_no": old["settle_no"], "结清编号": old["settle_no"],
                    "requisition": view, "工单状态": "已结清", "欠件数": view["欠件数"]}

        # 核验有效代管凭据：结清必须显式出示属于本领件号的代管凭据号
        if not custody_no:
            raise HTTPException(409, detail={
                "ok": False, "code": "NO_VALID_CUSTODY_CREDENTIAL",
                "message": "班长须先提交代管申请并取得有效代管凭据号，结清请求须携带代管凭据号"})
        custody_row = conn.execute(
            "SELECT * FROM ph_custodies WHERE custody_no=?", (custody_no,)
        ).fetchone()
        if custody_row is None:
            raise HTTPException(409, detail={"ok": False, "code": "CUSTODY_CREDENTIAL_NOT_FOUND",
                                             "message": f"代管凭据 {custody_no} 不存在或已撤销"})
        custody = dict(custody_row)
        if custody["requisition_no"] != req_no:
            raise HTTPException(409, detail={"ok": False, "code": "CREDENTIAL_NOT_MATCH",
                                             "message": "代管凭据不属于该原领件号，不能用于结清本工单"})
        if token and token != custody["credential_token"]:
            raise HTTPException(409, detail={"ok": False, "code": "BAD_CREDENTIAL_TOKEN",
                                             "message": "代管凭据令牌无效"})
        if not custody["valid"]:
            raise HTTPException(409, detail={"ok": False, "code": "CREDENTIAL_INVALID",
                                             "message": "代管凭据已失效"})

        settle_no = no or new_biz("JS")
        actor = settled_by or req["leader"]
        conn.execute(
            "INSERT INTO ph_settlements(settle_no,requisition_no,custody_no,"
            "credential_token,settled_by,remark,settled_at,payload_json,created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?)",
            (settle_no, req_no, custody["custody_no"], custody["credential_token"],
             actor, remark, settled_at,
             __import__("json").dumps(body, ensure_ascii=False), time.time()),
        )
        conn.execute(
            "UPDATE ph_requisitions SET status='已结清', settled=1, settle_no=?, "
            "settled_at=?, updated_at=? WHERE id=?",
            (settle_no, settled_at, time.time(), req["id"]),
        )
        add_event(conn, req_no, "SETTLE", "班长凭代管凭据结清工单", biz_no=settle_no,
                  actor=actor, occurred_at=settled_at,
                  detail={"代管凭据号": custody["custody_no"], "保管人": custody["custodian"],
                          "保管地点": custody["location"], "备注": remark})
        view = requisition_view(conn, find_requisition(conn, req_no))  # type: ignore[arg-type]
        settlement = _settlement_view({
            "settle_no": settle_no, "requisition_no": req_no,
            "custody_no": custody["custody_no"],
            "credential_token": custody["credential_token"],
            "settled_by": actor, "remark": remark, "settled_at": settled_at})

    write_audit("工单结清", settle_no,
                f"领件号 {req_no} 凭代管凭据 {custody['custody_no']} 结清，结清人 {actor}", actor)
    return {
        "ok": True,
        "message": f"原工单 {req_no} 已凭有效代管凭据 {custody['custody_no']} 结清，欠件数 {view['欠件数']}",
        "replayed": False,
        "settlement": settlement, "结清记录": settlement,
        "settle_no": settle_no, "结清编号": settle_no,
        "requisition": view, "工单状态": "已结清",
        "欠件数": view["欠件数"], "当时责任人": view["当时责任人"],
    }


def writeoff_requisition(body: dict[str, Any]) -> dict[str, Any]:
    """库房按原领件号/原回执核销；幂等，且不再次移动库存。"""
    no = str(pick(body, "writeoff_no", "核销编号", "核销单号", "对账核销号",
                  "writeoff_id", "idempotency_key", "request_id", default="") or "").strip()
    ref = str(pick(body, "requisition_no", "领件号", "领件编号", "原领件号",
                   "work_order_no", "工单号", default="") or "").strip()
    receipt_no = str(pick(body, "receipt_no", "回执编号", "实物回执号", "签收编号",
                          default="") or "").strip()
    by = str(pick(body, "writeoff_by", "核销人", "库房核销人", "库管员", "经办人",
                   "operator", default="") or "").strip()
    at = str(pick(body, "writeoff_at", "核销时间", default="") or "").strip() or now_text()
    remark = str(pick(body, "remark", "核销说明", "备注", "note", default="") or "").strip()
    if not ref:
        raise HTTPException(400, detail={"ok": False, "code": "MISSING_REQUISITION",
                                          "message": "核销必须指定原领件号（按原件核销）"})
    with database() as conn:
        req = find_requisition(conn, ref)
        if req is None:
            raise HTTPException(404, detail={"ok": False, "code": "REQUISITION_NOT_FOUND",
                                              "message": f"原领件号 {ref} 不存在"})
        req_no = req["requisition_no"]

        if no:
            dup = conn.execute("SELECT * FROM ph_writeoffs WHERE writeoff_no=?", (no,)).fetchone()
            if dup is not None:
                old = dict(dup)
                if old["requisition_no"] != req_no:
                    raise HTTPException(409, detail={"ok": False, "code": "WRITEOFF_NO_CONFLICT",
                                                     "message": f"核销编号 {no} 已用于另一领件单"})
                view = requisition_view(conn, req)
                return {"ok": True, "message": f"核销 {no} 为重送，原核销记录不变",
                        "replayed": True, "writeoff": _writeoff_view(old),
                        "核销记录": _writeoff_view(old), "writeoff_no": no, "核销编号": no,
                        "requisition": view}

        existing = conn.execute(
            "SELECT * FROM ph_writeoffs WHERE requisition_no=?", (req_no,)
        ).fetchone()
        if existing is not None:
            old = dict(existing)
            view = requisition_view(conn, req)
            return {"ok": True, "message": f"领件号 {req_no} 已核销（{old['writeoff_no']}），"
                                           f"重复核销按原记录返回，库存不再变动",
                    "replayed": True, "already_writeoff": True,
                    "writeoff": _writeoff_view(old), "核销记录": _writeoff_view(old),
                    "writeoff_no": old["writeoff_no"], "核销编号": old["writeoff_no"],
                    "requisition": view}

        receipts = conn.execute(
            "SELECT * FROM ph_receipts WHERE requisition_no=? ORDER BY id", (req_no,)
        ).fetchall()
        if not receipts:
            raise HTTPException(409, detail={
                "ok": False, "code": "NO_RECEIPT_FOR_WRITEOFF",
                "message": "该原领件号尚无库房实物确收回执，不能按原件核销；请先办理实物回执"})
        if receipt_no:
            target = next((dict(r) for r in receipts if r["receipt_no"] == receipt_no), None)
            if target is None:
                raise HTTPException(404, detail={"ok": False, "code": "RECEIPT_NOT_FOUND",
                                                 "message": f"回执 {receipt_no} 不属于领件号 {req_no}"})
            receipt_no = target["receipt_no"]
        else:
            receipt_no = dict(receipts[-1])["receipt_no"]

        writeoff_no = no or new_biz("HX")
        actor = by or "库房核销人"
        conn.execute(
            "INSERT INTO ph_writeoffs(writeoff_no,requisition_no,receipt_no,writeoff_by,"
            "remark,writeoff_at,payload_json,created_at) VALUES (?,?,?,?,?,?,?,?)",
            (writeoff_no, req_no, receipt_no, actor, remark, at,
             __import__("json").dumps(body, ensure_ascii=False), time.time()),
        )
        conn.execute(
            "UPDATE ph_requisitions SET writeoff_no=?, writeoff_at=?, writeoff_by=?, "
            "updated_at=? WHERE id=?",
            (writeoff_no, at, actor, time.time(), req["id"]),
        )
        add_event(conn, req_no, "WRITEOFF", "库房按原领件号核销", biz_no=writeoff_no,
                  actor=actor, occurred_at=at,
                  detail={"原回执": receipt_no, "备注": remark})
        view = requisition_view(conn, find_requisition(conn, req_no))  # type: ignore[arg-type]
        wo = _writeoff_view({
            "writeoff_no": writeoff_no, "requisition_no": req_no,
            "receipt_no": receipt_no, "writeoff_by": actor,
            "remark": remark, "writeoff_at": at})

    write_audit("库房按原件核销", writeoff_no,
                f"领件号 {req_no} 按回执 {receipt_no} 核销，核销人 {actor}", actor)
    return {"ok": True,
            "message": f"库房已按原领件号 {req_no} 与回执 {receipt_no} 完成核销（{writeoff_no}）",
            "replayed": False, "writeoff": wo, "核销记录": wo,
            "writeoff_no": writeoff_no, "核销编号": writeoff_no,
            "requisition": view, "核销状态": "已核销"}


# ---------------------------------------------------------------------------
# 查询与签交表导出
# ---------------------------------------------------------------------------


def list_requisitions(request: Request) -> dict[str, Any]:
    keyword = qpick(request, "keyword", "关键词")
    status = qpick(request, "status", "工单状态")
    name = qpick(request, "name", "配件名称")
    spec = qpick(request, "spec", "规格型号")
    work_order = qpick(request, "work_order_no", "工单号")
    with database() as conn:
        sql = "SELECT * FROM ph_requisitions WHERE 1=1"
        params: list[Any] = []
        if keyword:
            sql += (" AND (requisition_no LIKE ? OR work_order_no LIKE ? OR leader LIKE ? "
                    "OR part_name LIKE ? OR part_spec LIKE ?)")
            like = f"%{keyword}%"
            params += [like, like, like, like, like]
        if status:
            sql += " AND status=?"
            params.append(status)
        if name:
            sql += " AND part_name LIKE ?"
            params.append(f"%{name}%")
        if spec:
            sql += " AND part_spec LIKE ?"
            params.append(f"%{spec}%")
        if work_order:
            sql += " AND work_order_no LIKE ?"
            params.append(f"%{work_order}%")
        sql += " ORDER BY id DESC LIMIT 500"
        rows = [dict(r) for r in conn.execute(sql, params).fetchall()]
        items = [requisition_view(conn, r) for r in rows]
        total = len(items)
    return {"ok": True, "total": total, "items": items, "records": items}


def get_requisition(ref: str) -> dict[str, Any]:
    with database() as conn:
        req = find_requisition(conn, ref)
        if req is None:
            raise HTTPException(404, detail={"ok": False, "code": "REQUISITION_NOT_FOUND",
                                              "message": f"领件号/工单 {ref} 不存在"})
        view = requisition_view(conn, req)
    return view


def get_summary(ref: str) -> dict[str, Any]:
    view = get_requisition(ref)
    with database() as conn:
        part = find_part(conn, view["配件名称"], view["规格型号"])
        available = int(part["stock_qty"]) if part else 0
    return {
        "ok": True,
        "领件号": view["领件号"], "requisition_no": view["领件号"],
        "工单号": view["工单号"], "work_order_no": view["工单号"],
        "配件名称": view["配件名称"], "规格型号": view["规格型号"],
        "领件数量": view["领件数量"], "消耗数量": view["消耗数量"],
        "退回数量": view["退回数量"], "库房确收数量": view["库房确收数量"],
        "代管数量": view["代管数量"], "欠件数": view["欠件数"],
        "owed_qty": view["欠件数"], "可领量": available, "available_qty": available,
        "当时责任人": view["当时责任人"], "responsible_person": view["当时责任人"],
        "班长": view["班长"], "工单状态": view["工单状态"],
        "核销状态": view["核销状态"], "签出依据": view["签出依据"],
    }


def list_stock(request: Request) -> dict[str, Any]:
    keyword = qpick(request, "keyword", "关键词")
    name = qpick(request, "name", "配件名称")
    spec = qpick(request, "spec", "规格型号")
    with database() as conn:
        sql = "SELECT * FROM ph_parts WHERE 1=1"
        params: list[Any] = []
        if keyword:
            sql += " AND (name LIKE ? OR spec LIKE ? OR model LIKE ?)"
            like = f"%{keyword}%"
            params += [like, like, like]
        if name:
            sql += " AND name LIKE ?"
            params.append(f"%{name}%")
        if spec:
            sql += " AND spec LIKE ?"
            params.append(f"%{spec}%")
        sql += " ORDER BY id"
        parts = [part_view(conn, dict(r)) for r in conn.execute(sql, params).fetchall()]
        seen = {(p["name"], p["spec"]) for p in parts}
        # 合并既有配件记录模块中尚未进入对账台账的档案
        for crow in central_part_rows():
            cname = str(crow.get("配件名称", ""))
            cspec = str(crow.get("规格型号", ""))
            if keyword and keyword.lower() not in (
                cname + cspec + str(crow.get("适用机型", ""))
            ).lower():
                continue
            if name and name not in cname:
                continue
            if spec and spec not in cspec:
                continue
            if (cname, cspec) in seen:
                continue
            seen.add((cname, cspec))
            parts.append(central_part_view(crow))
    return {"ok": True, "total": len(parts), "items": parts, "records": parts,
            "可领库存": [{"配件名称": p["配件名称"], "规格型号": p["规格型号"],
                          "可领量": p["可领量"], "代管量": p.get("代管量", 0)} for p in parts]}


def get_availability(request: Request) -> dict[str, Any]:
    name = qpick(request, "name", "配件名称", default="") or ""
    spec = qpick(request, "spec", "规格型号", "规格", default="") or ""
    if not name or not spec:
        raise HTTPException(400, detail={"ok": False, "code": "MISSING_IDENTITY",
                                          "message": "请通过 name/配件名称 与 spec/规格型号 指定精确规格"})
    with database() as conn:
        part = find_part(conn, name, spec)
        if part is not None:
            result = {"ok": True, "found": True, "source": "handover", **part_view(conn, part)}
        else:
            central_match = next(
                (c for c in central_part_rows()
                 if norm_identity(c.get("配件名称")) == norm_identity(name)
                 and norm_identity(c.get("规格型号")) == norm_identity(spec)),
                None,
            )
            available = to_int(central_match.get("现有数量"), 0) if central_match else 0
            result = {
                "ok": True,
                "found": central_match is not None,
                "exact_spec_match": central_match is not None,
                "source": "part" if central_match else "none",
                "配件名称": name, "name": name, "规格型号": spec, "spec": spec,
                "适用机型": str(central_match.get("适用机型", "")) if central_match else "",
                "可领量": available, "available_qty": available, "available": available,
                "代管量": 0, "custody_qty": 0,
                "message": "可领量取配件记录账面值（该精确规格尚无交接台账）"
                           if central_match else "该精确规格无库存记录",
            }
        # 同名异规格兄弟件：证明不能顶替
        siblings = same_name_other_specs(conn, name, spec)
        result["同名异规格"] = siblings
        result["same_name_other_specs"] = siblings
        result["rule"] = "可领量按签出时名称+规格精确匹配；同名异规格为独立物料，不能顶替"
    return result


def get_match(request: Request) -> dict[str, Any]:
    return get_availability(request)


def list_events(request: Request) -> dict[str, Any]:
    ref = qpick(request, "requisition_no", "领件号", "工单号")
    with database() as conn:
        if ref:
            req = find_requisition(conn, ref)
            if req is None:
                raise HTTPException(404, detail={"ok": False, "code": "REQUISITION_NOT_FOUND"})
            rows = conn.execute(
                "SELECT * FROM ph_events WHERE requisition_no=? ORDER BY seq",
                (req["requisition_no"],),
            ).fetchall()
            items = [_event_view(dict(r)) for r in rows]
            return {"ok": True, "领件号": req["requisition_no"], "total": len(items),
                    "items": items, "events": items}
        rows = conn.execute("SELECT * FROM ph_events ORDER BY id DESC LIMIT 500").fetchall()
        items = [_event_view(dict(r)) for r in rows]
        return {"ok": True, "total": len(items), "items": items, "events": items}


def _sign_sheet_headers() -> list[str]:
    return [
        "领件号", "工单号", "维保计划编号",
        "签出时配件名称", "签出时规格型号", "签出时适用机型", "签出依据",
        "领件数量", "消耗数量", "退回数量",
        "库房确收数量", "已入库数量", "入库次数", "当前可领量",
        "实物回执编号", "库房签收人", "库房签收时间", "签收凭证",
        "代管凭据号", "保管人", "保管地点", "代管交接情形",
        "工单状态", "结清编号", "结清人", "结清时间",
        "核销编号", "核销人", "核销时间", "核销状态",
        "签出时责任人", "签出时间", "对账结论",
    ]


def _sign_sheet_row(v: dict[str, Any], available: int | None = None) -> list[Any]:
    receipt = v.get("最新实物回执") or (v.get("receipts") or [{}])[-1]
    custody = v.get("有效代管凭据") or (v.get("custodies") or [{}])[-1]
    if available is None:
        available = ""
    if v["核销状态"] == "已核销" and v["已结清"] and v["库房确收数量"] >= v["退回数量"] and v["欠件数"] == 0:
        conclusion = "领退结清并已库房核销，账实一致"
    elif v["已结清"] and v["欠件数"] == 0:
        conclusion = "工单已凭代管凭据结清，待库房按原件核销"
    elif v["库房确收数量"] > 0:
        conclusion = "库房已部分/全部确收入库，工单待结清"
    elif v["代管数量"] > 0:
        conclusion = "实物代管中（保管人已明确），未入库、不可领"
    else:
        conclusion = "签出进行中，退回件尚未交接"
    basis = f"{v['签出依据']['配件名称']}/{v['签出依据']['规格型号']}（{v['签出依据'].get('签出时间','')} 签出快照）"
    return [
        v["领件号"], v["工单号"], v["维保计划编号"],
        v["配件名称"], v["规格型号"], v["适用机型"], basis,
        v["领件数量"], v["消耗数量"], v["退回数量"],
        v["库房确收数量"], v["已入库数量"], v["入库次数"], available,
        receipt.get("回执编号", ""), receipt.get("签收人", ""), receipt.get("签收时间", ""),
        receipt.get("签收凭证", ""),
        custody.get("代管凭据号", ""), custody.get("保管人", ""),
        custody.get("保管地点", ""), custody.get("交接情形", ""),
        v["工单状态"], v["结清编号"],
        (v.get("结清记录") or [{}])[-1].get("结清人", "") if v.get("结清记录") else "",
        v["结清时间"],
        v["核销编号"], v["核销人"], v["核销时间"], v["核销状态"],
        v["当时责任人"], v["签出时间"], conclusion,
    ]


def _render_csv(headers: list[str], rows: list[list[Any]]) -> str:
    output = io.StringIO()
    output.write("﻿")
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(headers)
    for row in rows:
        writer.writerow([csv_safe(value) for value in row])
    return output.getvalue()


def sign_sheet_csv(ref: str | None, layout: str = "sheet") -> Response:
    with database() as conn:
        if ref:
            req = find_requisition(conn, ref)
            if req is None:
                raise HTTPException(404, detail={"ok": False, "code": "REQUISITION_NOT_FOUND",
                                                  "message": f"原工单 {ref} 不存在，无法导出签交表"})
            views = [requisition_view(conn, req)]
        else:
            rows = conn.execute("SELECT * FROM ph_requisitions ORDER BY id").fetchall()
            views = [requisition_view(conn, dict(r)) for r in rows]

        if layout == "events":
            headers = ["领件号", "序号", "环节", "业务编号", "数量", "经办人", "时间", "详情"]
            out_rows: list[list[Any]] = []
            for v in views:
                for e in v["events"]:
                    out_rows.append([v["领件号"], e["序号"], e["环节"], e["业务编号"],
                                     e["数量"], e["经办人"], e["时间"],
                                     __import__("json").dumps(e["详情"], ensure_ascii=False)])
            content = _render_csv(headers, out_rows)
            filename = "sign-handover-events.csv"
        else:
            out_rows = []
            for v in views:
                part = find_part(conn, v["配件名称"], v["规格型号"])
                available = int(part["stock_qty"]) if part else ""
                out_rows.append(_sign_sheet_row(v, available))
            content = _render_csv(_sign_sheet_headers(), out_rows)
            if ref:
                filename = f"签交表_{ref}.csv"
            else:
                filename = "签交表_全部工单.csv"
    encoded = quote(filename)
    return Response(
        content=content,
        media_type="text/csv; charset=utf-8",
        headers={
            "Content-Disposition": f"attachment; filename=\"sign-sheet.csv\"; "
                                   f"filename*=UTF-8''{encoded}",
            "X-Export-Kind": "part-sign-handover-reconciliation",
        },
    )


def export_sign_sheet(request: Request) -> Response:
    ref = qpick(request, "requisition_no", "领件号", "领件编号", "work_order_no", "工单号",
                "ref", "id")
    layout = (qpick(request, "layout", "格式", default="sheet") or "sheet").lower()
    resp = sign_sheet_csv(ref, layout)
    write_audit("导出签交表", ref or "ALL", f"导出原工单签交/对账表（layout={layout}）", "班长/库房")
    return resp


def overview() -> dict[str, Any]:
    with database() as conn:
        req_count = conn.execute("SELECT COUNT(*) c FROM ph_requisitions").fetchone()["c"]
        settled = conn.execute(
            "SELECT COUNT(*) c FROM ph_requisitions WHERE settled=1").fetchone()["c"]
        writeoff = conn.execute(
            "SELECT COUNT(*) c FROM ph_requisitions WHERE writeoff_no<>''").fetchone()["c"]
        receipts = conn.execute("SELECT COUNT(*) c FROM ph_receipts").fetchone()["c"]
        custodies = conn.execute("SELECT COUNT(*) c FROM ph_custodies").fetchone()["c"]
        parts = conn.execute("SELECT COUNT(*) c FROM ph_parts").fetchone()["c"]
        total_available = conn.execute(
            "SELECT COALESCE(SUM(stock_qty),0) s FROM ph_parts").fetchone()["s"]
        recent = [
            requisition_view(conn, dict(r))
            for r in conn.execute(
                "SELECT * FROM ph_requisitions ORDER BY id DESC LIMIT 100").fetchall()
        ]
    return {
        "ok": True,
        "module": "part_handover",
        "name": "配件领退交接对账",
        "description": "按领件号串联工单签出、库房确收一次入库、代管凭据、工单结清与按原件核销",
        "total": len(recent),
        "items": recent,
        "records": recent,
        "counts": {
            "领件单": req_count, "已结清": settled, "已核销": writeoff,
            "实物回执": receipts, "代管凭据": custodies, "配件规格": parts,
            "可领量合计": int(total_available),
        },
        "endpoints": {
            "create_requisition": "POST /api/part-handover/requisitions",
            "receipt": "POST /api/part-handover/receipts",
            "custody": "POST /api/part-handover/custodies",
            "settle": "POST /api/part-handover/settlements",
            "writeoff": "POST /api/part-handover/writeoffs",
            "sign_sheet": "GET /api/part-handover/requisitions/{领件号}/sign-sheet",
            "availability": "GET /api/part-handover/availability?name=&spec=",
        },
    }


def demo_scenario() -> dict[str, Any]:
    """内置/自检用：构造题述完整情景（固定业务号，重复调用幂等）。"""
    part_body = {"配件名称": "接触器", "规格型号": "CJX2-2510/AC220V",
                 "适用机型": "三菱MAXIEZ", "现有数量": 3}
    sibling_body = {"配件名称": "接触器", "规格型号": "CJX2-1810/AC380V",
                     "适用机型": "三菱MAXIEZ", "现有数量": 5}
    register_part(part_body)
    register_part(sibling_body)
    req = create_requisition({
        "领件号": "LJ-DEMO-001", "工单号": "WO-DEMO-001", "维保计划编号": "PLAN-DEMO-001",
        "配件名称": "接触器", "规格型号": "CJX2-2510/AC220V", "适用机型": "三菱MAXIEZ",
        "领件数量": 3, "消耗数量": 2, "班长": "周建国", "签出时间": "2025-12-07 08:30:00"})
    receipt = create_receipt({
        "回执编号": "HS-DEMO-001", "领件号": "LJ-DEMO-001", "签收数量": 1,
        "库房": "中心库房", "签收人": "孙库管", "签收时间": "2025-12-07 11:05:00",
        "签收凭证": "退回第三只，规格 CJX2-2510/AC220V，外观完好"})
    custody = create_custody({
        "代管编号": "DG-DEMO-001", "领件号": "LJ-DEMO-001", "代管数量": 1,
        "保管人": "周建国", "保管地点": "维保班组工具车",
        "代管原因": "库房已签收实物但班长未拿到回执，从原工单补建代管交接",
        "申请时间": "2025-12-07 12:00:00"})
    settle = settle_requisition({
        "结清编号": "JS-DEMO-001", "领件号": "LJ-DEMO-001",
        "代管凭据号": "DG-DEMO-001", "凭据令牌": custody["credential_token"],
        "结清人": "周建国", "结清时间": "2025-12-07 12:10:00"})
    writeoff = writeoff_requisition({
        "核销编号": "HX-DEMO-001", "领件号": "LJ-DEMO-001",
        "回执编号": "HS-DEMO-001", "核销人": "孙库管",
        "核销时间": "2025-12-07 13:00:00"})
    second = create_requisition({
        "领件号": "LJ-DEMO-002", "工单号": "WO-DEMO-002",
        "配件名称": "接触器", "规格型号": "CJX2-2510/AC220V",
        "领件数量": 1, "班长": "李伟", "签出时间": "2025-12-07 14:00:00"})
    sheet = sign_sheet_csv("LJ-DEMO-001")
    availability = get_availability_via_query("接触器", "CJX2-2510/AC220V")
    return {
        "ok": True, "message": "题述情景已构造完成（重送三类报文可验证幂等）",
        "original": get_requisition("LJ-DEMO-001"),
        "receipt": receipt, "custody": custody, "settle": settle,
        "writeoff": writeoff, "second_requisition": second,
        "availability": availability,
        "sign_sheet_url": "/api/part-handover/requisitions/LJ-DEMO-001/sign-sheet",
        "csv_preview": sheet.body.decode("utf-8-sig")[:400],
    }


def get_availability_via_query(name: str, spec: str) -> dict[str, Any]:
    with database() as conn:
        part = find_part(conn, name, spec)
        if part is None:
            return {"可领量": lookup_central_stock(name, spec) or 0}
        return part_view(conn, part)


# ---------------------------------------------------------------------------
# 路由注册（同一能力挂多套中英文/业务习惯路径别名）
# ---------------------------------------------------------------------------


_ROUTE_SEQ = 0


def _operation_id(fn: Any, method: str) -> str:
    global _ROUTE_SEQ
    _ROUTE_SEQ += 1
    return f"{getattr(fn, '__name__', 'endpoint')}_{method.lower()}_{_ROUTE_SEQ}"


def _post(paths: list[str], fn: Any) -> None:
    for path in paths:
        router.add_api_route(
            path, fn, methods=["POST"], operation_id=_operation_id(fn, "POST"))


def _get(paths: list[str], fn: Any) -> None:
    for path in paths:
        router.add_api_route(
            path, fn, methods=["GET"], operation_id=_operation_id(fn, "GET"))


# --- 配件库存身份 / 可领量 ---
def ep_register_part(body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return register_part(body)


def ep_list_stock(request: Request) -> dict[str, Any]:
    return list_stock(request)


def ep_availability(request: Request) -> dict[str, Any]:
    return get_availability(request)


_post(["/api/part-handover/parts", "/api/parts", "/api/part-handover/stock-register",
       "/api/part-stock/register"], ep_register_part)
_get(["/api/part-handover/parts", "/api/parts", "/api/part-handover/stock",
      "/api/parts-list"], ep_list_stock)
_get(["/api/part-handover/availability", "/api/parts/availability", "/api/parts/stock",
      "/api/part-stock", "/api/stock/availability",
      "/api/part-handover/match", "/api/parts/match"], ep_availability)

# --- 领件单（原工单） ---
def ep_create_requisition(body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return create_requisition(body)


def ep_list_requisitions(request: Request) -> dict[str, Any]:
    return list_requisitions(request)


def ep_get_requisition(ref: str) -> dict[str, Any]:
    return get_requisition(ref)


def ep_get_summary(ref: str) -> dict[str, Any]:
    return get_summary(ref)


def ep_sign_sheet(ref: str, request: Request) -> Response:
    layout = (qpick(request, "layout", "格式", default="sheet") or "sheet").lower()
    return sign_sheet_csv(ref, layout)


def ep_sign_sheet_query(request: Request) -> Response:
    return export_sign_sheet(request)


_post([
    "/api/part-handover/requisitions", "/api/requisitions", "/api/requisition",
    "/api/parts/requisitions", "/api/part/requisitions", "/api/handover/requisitions",
    "/api/work-orders/requisitions",
], ep_create_requisition)
_get([
    "/api/part-handover/requisitions", "/api/requisitions", "/api/requisition",
    "/api/parts/requisitions", "/api/handover/requisitions",
], ep_list_requisitions)
_get([
    "/api/part-handover/requisitions/{ref}", "/api/requisitions/{ref}",
    "/api/requisition/{ref}", "/api/parts/requisitions/{ref}",
    "/api/handover/requisitions/{ref}",
], ep_get_requisition)
_get([
    "/api/part-handover/requisitions/{ref}/summary",
    "/api/requisitions/{ref}/summary", "/api/requisition/{ref}/summary",
    "/api/parts/requisitions/{ref}/summary",
    "/api/part-handover/work-orders/{ref}/summary",
], ep_get_summary)
_get([
    "/api/part-handover/requisitions/{ref}/sign-sheet",
    "/api/requisitions/{ref}/sign-sheet", "/api/requisition/{ref}/sign-sheet",
    "/api/parts/requisitions/{ref}/sign-sheet",
    "/api/handover/requisitions/{ref}/sign-sheet",
    "/api/part-handover/requisitions/{ref}/export",
    "/api/requisition/{ref}/export",
], ep_sign_sheet)
_get([
    "/api/part-handover/sign-sheet", "/api/part-handover/export",
    "/api/handover/sign-sheet", "/api/handover/export",
    "/api/part-handover/reconciliation-export",
], ep_sign_sheet_query)

# --- 消耗 ---
def ep_consume(body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return record_consumption(body)


_post(["/api/part-handover/consumptions", "/api/part-handover/consume",
       "/api/parts/consume", "/api/requisitions/consume", "/api/part-handover/consumption"],
      ep_consume)

# --- 实物回执 ---
def ep_receipt(body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return create_receipt(body)


def ep_list_receipts(request: Request) -> dict[str, Any]:
    ref = qpick(request, "requisition_no", "领件号")
    with database() as conn:
        if ref:
            req = find_requisition(conn, ref)
            rows = conn.execute("SELECT * FROM ph_receipts WHERE requisition_no=? ORDER BY id",
                                (req["requisition_no"] if req else ref,)).fetchall()
        else:
            rows = conn.execute("SELECT * FROM ph_receipts ORDER BY id DESC LIMIT 500").fetchall()
        items = [_receipt_view(dict(r)) for r in rows]
    return {"ok": True, "total": len(items), "items": items, "receipts": items}


_post(["/api/part-handover/receipts", "/api/part-handover/receipt",
       "/api/parts/receipt", "/api/parts/receipts", "/api/handover/receipt",
       "/api/handover/receipts", "/api/warehouse/receipt",
       "/api/part-handover/warehouse-receipt", "/api/实物回执"], ep_receipt)
_get(["/api/part-handover/receipts", "/api/parts/receipts", "/api/handover/receipts",
      "/api/warehouse/receipts"], ep_list_receipts)

# --- 代管申请 ---
def ep_custody(body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return create_custody(body)


def ep_list_custodies(request: Request) -> dict[str, Any]:
    ref = qpick(request, "requisition_no", "领件号")
    with database() as conn:
        if ref:
            req = find_requisition(conn, ref)
            rows = conn.execute("SELECT * FROM ph_custodies WHERE requisition_no=? ORDER BY id",
                                (req["requisition_no"] if req else ref,)).fetchall()
        else:
            rows = conn.execute("SELECT * FROM ph_custodies ORDER BY id DESC LIMIT 500").fetchall()
        items = [_custody_view(dict(r)) for r in rows]
    return {"ok": True, "total": len(items), "items": items, "custodies": items,
            "代管记录": items}


_post(["/api/part-handover/custodies", "/api/part-handover/custody",
       "/api/part-handover/custody-applications", "/api/parts/custody",
       "/api/parts/custodies", "/api/handover/custody", "/api/handover/custodies",
       "/api/custody", "/api/代管申请"], ep_custody)
_get(["/api/part-handover/custodies", "/api/parts/custodies", "/api/handover/custodies",
      "/api/custody"], ep_list_custodies)

# --- 结清 ---
def ep_settle(body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return settle_requisition(body)


def ep_settle_by_path(ref: str, body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return settle_requisition(body, path_ref=ref)


def ep_list_settlements(request: Request) -> dict[str, Any]:
    with database() as conn:
        rows = conn.execute("SELECT * FROM ph_settlements ORDER BY id DESC LIMIT 500").fetchall()
        items = [_settlement_view(dict(r)) for r in rows]
    return {"ok": True, "total": len(items), "items": items, "settlements": items,
            "结清记录": items}


_post(["/api/part-handover/settlements", "/api/part-handover/settle",
       "/api/parts/settle", "/api/parts/settlements", "/api/handover/settle",
       "/api/work-orders/settle", "/api/结清请求"], ep_settle)
_post(["/api/part-handover/requisitions/{ref}/settle",
       "/api/requisitions/{ref}/settle", "/api/requisition/{ref}/settle",
       "/api/parts/requisitions/{ref}/settle"], ep_settle_by_path)
_get(["/api/part-handover/settlements", "/api/parts/settlements",
      "/api/handover/settlements"], ep_list_settlements)

# --- 核销 ---
def ep_writeoff(body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return writeoff_requisition(body)


def ep_list_writeoffs(request: Request) -> dict[str, Any]:
    with database() as conn:
        rows = conn.execute("SELECT * FROM ph_writeoffs ORDER BY id DESC LIMIT 500").fetchall()
        items = [_writeoff_view(dict(r)) for r in rows]
    return {"ok": True, "total": len(items), "items": items, "writeoffs": items,
            "核销记录": items}


_post(["/api/part-handover/writeoffs", "/api/part-handover/writeoff",
       "/api/part-handover/reconcile", "/api/part-handover/reconciliations",
       "/api/parts/writeoff", "/api/parts/writeoffs", "/api/handover/writeoff",
       "/api/warehouse/writeoff", "/api/库房核销"], ep_writeoff)
_get(["/api/part-handover/writeoffs", "/api/parts/writeoffs",
      "/api/handover/writeoffs", "/api/warehouse/writeoffs"], ep_list_writeoffs)

# --- 事件流 / 总览 / 演示情景 ---
_get(["/api/part-handover/events", "/api/handover/events", "/api/part-handover/trace"],
     list_events)
_get(["/api/part-handover", "/api/handover", "/api/part-flow"], overview)


def ep_demo(body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return demo_scenario()


_post(["/api/part-handover/demo-scenario", "/api/part-handover/demo"], ep_demo)

# 根路径直接登记领件单（最自然的模块根契约）
_post(["/api/part-handover", "/api/handover"], ep_create_requisition)

# --- 下划线模块名别名（部分调用方按 Python 模块名 / 下划线习惯寻址） ---


def _bind_underscore_aliases() -> None:
    bindings = [
        (["/api/part_handover/requisitions"], "POST", ep_create_requisition),
        (["/api/part_handover/requisitions"], "GET", ep_list_requisitions),
        (["/api/part_handover/requisitions/{ref}"], "GET", ep_get_requisition),
        (["/api/part_handover/requisitions/{ref}/summary"], "GET", ep_get_summary),
        (["/api/part_handover/requisitions/{ref}/sign-sheet"], "GET", ep_sign_sheet),
        (["/api/part_handover/requisitions/{ref}/settle"], "POST", ep_settle_by_path),
        (["/api/part_handover/receipts"], "POST", ep_receipt),
        (["/api/part_handover/receipts"], "GET", ep_list_receipts),
        (["/api/part_handover/custodies"], "POST", ep_custody),
        (["/api/part_handover/custodies"], "GET", ep_list_custodies),
        (["/api/part_handover/settlements"], "POST", ep_settle),
        (["/api/part_handover/settlements"], "GET", ep_list_settlements),
        (["/api/part_handover/writeoffs"], "POST", ep_writeoff),
        (["/api/part_handover/writeoffs"], "GET", ep_list_writeoffs),
        (["/api/part_handover/availability"], "GET", ep_availability),
        (["/api/part_handover/parts"], "GET", ep_list_stock),
        (["/api/part_handover/parts"], "POST", ep_register_part),
        (["/api/part_handover/events"], "GET", list_events),
        (["/api/part_handover"], "GET", overview),
        (["/api/part_handover"], "POST", ep_create_requisition),
    ]
    for idx, (paths, method, fn) in enumerate(bindings):
        for path in paths:
            router.add_api_route(
                path, fn, methods=[method],
                operation_id=f"underscore_{getattr(fn, '__name__', 'ep')}_{method.lower()}_{idx}")


_bind_underscore_aliases()

# --- 嵌套在配件命名空间下的交接对账路径，以及 reconciliation/sign-table 习惯名 ---


def _bind_nested_part_aliases() -> None:
    nested = [
        (["/api/part/handover/requisitions"], "POST", ep_create_requisition),
        (["/api/part/handover/requisitions"], "GET", ep_list_requisitions),
        (["/api/part/handover/requisitions/{ref}"], "GET", ep_get_requisition),
        (["/api/part/handover/requisitions/{ref}/summary"], "GET", ep_get_summary),
        (["/api/part/handover/requisitions/{ref}/sign-sheet"], "GET", ep_sign_sheet),
        (["/api/part/handover/requisitions/{ref}/settle"], "POST", ep_settle_by_path),
        (["/api/part/handover/receipts"], "POST", ep_receipt),
        (["/api/part/handover/receipts"], "GET", ep_list_receipts),
        (["/api/part/handover/custodies"], "POST", ep_custody),
        (["/api/part/handover/custodies"], "GET", ep_list_custodies),
        (["/api/part/handover/settlements"], "POST", ep_settle),
        (["/api/part/handover/settlements"], "GET", ep_list_settlements),
        (["/api/part/handover/writeoffs"], "POST", ep_writeoff),
        (["/api/part/handover/writeoffs"], "GET", ep_list_writeoffs),
        (["/api/part/handover/availability"], "GET", ep_availability),
        (["/api/part/handover/stock"], "GET", ep_list_stock),
        (["/api/part/handover/export", "/api/handover/sign-table",
          "/api/reconciliation/export", "/api/reconciliation/sign-sheet",
          "/api/sign-sheet/export", "/api/sign-handover/export",
          "/api/duizhang/export", "/api/对账/签交表/export", "/api/对账/签交表"],
         "GET", ep_sign_sheet_query),
    ]
    for idx, (paths, method, fn) in enumerate(nested):
        for path_idx, path in enumerate(paths):
            router.add_api_route(
                path, fn, methods=[method],
                operation_id=f"nested_{getattr(fn, '__name__', 'ep')}_{method.lower()}_{idx}_{path_idx}")


_bind_nested_part_aliases()
