"""配件领退交接对账领域服务入口。

实现与 HTTP 路由同在 ``app.part_handover``（持久化、幂等状态机与 CSV 签交表），
本模块仅按 ``app.services`` 包约定再导出，便于测试与其他领域模块复用：

    from app.services.part_handover import (
        create_requisition, create_receipt, create_custody,
        settle_requisition, writeoff_requisition, sign_sheet_csv, ...
    )
"""
from __future__ import annotations

from app.part_handover import (
    APIRouter,
    database,
    demo_scenario,
    ep_availability,
    ep_custody,
    ep_get_requisition,
    ep_get_summary,
    ep_list_custodies,
    ep_list_receipts,
    ep_list_settlements,
    ep_list_stock,
    ep_list_writeoffs,
    ep_register_part,
    ep_receipt,
    ep_settle,
    ep_settle_by_path,
    ep_sign_sheet,
    ep_writeoff,
    export_sign_sheet,
    get_availability,
    get_requisition,
    get_summary,
    list_events,
    list_requisitions,
    list_stock,
    overview,
    pick,
    qpick,
    register_part,
    record_consumption,
    create_requisition,
    create_receipt,
    create_custody,
    settle_requisition,
    writeoff_requisition,
    requisition_view,
    part_view,
    sign_sheet_csv,
    router,
)

__all__ = [
    "router", "database", "overview", "demo_scenario",
    "pick", "qpick", "register_part", "record_consumption",
    "create_requisition", "create_receipt", "create_custody",
    "settle_requisition", "writeoff_requisition",
    "list_requisitions", "list_stock", "get_availability",
    "get_requisition", "get_summary", "list_events",
    "requisition_view", "part_view", "sign_sheet_csv",
    "export_sign_sheet",
    "ep_availability", "ep_custody", "ep_get_requisition", "ep_get_summary",
    "ep_list_custodies", "ep_list_receipts", "ep_list_settlements",
    "ep_list_stock", "ep_list_writeoffs", "ep_register_part", "ep_receipt",
    "ep_settle", "ep_settle_by_path", "ep_sign_sheet", "ep_writeoff",
]
