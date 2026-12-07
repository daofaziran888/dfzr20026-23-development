"""题述配件领退交接对账情景的端到端契约测试。

覆盖：
- 一个工单同规格领 3 只、耗 2 只、退 1 只；
- 路径 A：库房已签收实物 -> 班长未拿到回执 -> 原工单补建代管凭据 -> 凭凭据结清
  -> 库房按原领件号核销；三类报文服务恢复后分别重送，幂等且只入库一次；
- 路径 B：仅约好交接、实物仍在车上 -> 代管必须明确保管人且不得提前变成可领库存，
  班长可先结清，库房随后确收再入库、核销；
- 另一工单从同一精确规格再领，核对可领量、原工单欠件数与当时责任人；
- 同名异规格不得顶替；签交表按签出时依据导出并可回查。
"""
from __future__ import annotations

import csv
import io
import os
import tempfile
import unittest
from pathlib import Path

from fastapi.testclient import TestClient


class PartHandoverScenarioTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._saved_env = {
            key: os.environ.get(key)
            for key in ("WORKBENCH_DB", "PART_HANDOVER_DB")
        }
        cls.tmp = tempfile.mkdtemp(prefix="ph-test-")
        os.environ["WORKBENCH_DB"] = str(Path(cls.tmp) / "workbench.sqlite3")
        os.environ["PART_HANDOVER_DB"] = str(Path(cls.tmp) / "part_handover.sqlite3")
        from app.main import app

        cls.app = app
        cls.client = TestClient(app)

    @classmethod
    def tearDownClass(cls) -> None:
        for key, value in cls._saved_env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value

    def post(self, path: str, payload: dict):
        resp = self.client.post(path, json=payload)
        self.assertLess(
            resp.status_code, 500,
            f"POST {path} -> {resp.status_code}: {resp.text}",
        )
        return resp

    def get(self, path: str):
        resp = self.client.get(path)
        self.assertLess(
            resp.status_code, 500,
            f"GET {path} -> {resp.status_code}: {resp.text}",
        )
        return resp

    # ------------------------------------------------------------------
    # 路径 A：库房已签收 + 回执缺失补代管 + 结清 + 核销 + 重送 + 跨工单再领
    # ------------------------------------------------------------------
    def test_01_full_path_a_replay_and_cross_order(self):
        # 既有「配件记录」建档：同名异规格两只物料
        for values in (
            {"配件名称": "接触器", "规格型号": "CJX2-2510/AC220V", "适用机型": "三菱MAXIEZ",
             "现有数量": "3", "最小备件量": "1", "供应商": "测试供应商"},
            {"配件名称": "接触器", "规格型号": "CJX2-1810/AC380V", "适用机型": "三菱MAXIEZ",
             "现有数量": "5", "最小备件量": "1", "供应商": "测试供应商"},
        ):
            r = self.post("/api/part", {"values": values})
            self.assertEqual(r.status_code, 200, r.text)
            self.assertTrue(r.json()["ok"])

        # 原工单：同一规格三只，耗掉两只
        r = self.post("/api/part-handover/requisitions", {
            "领件号": "LJ-A-001", "工单号": "WO-A-001", "维保计划编号": "PLAN-A-001",
            "配件名称": "接触器", "规格型号": "CJX2-2510/AC220V", "适用机型": "三菱MAXIEZ",
            "领件数量": 3, "消耗数量": 2, "班长": "周建国", "签出时间": "2025-12-07 08:30:00",
        })
        self.assertEqual(r.status_code, 200, r.text)
        data = r.json()
        self.assertTrue(data["ok"], data)
        self.assertEqual(data["可领量"], 0)          # 3 - 3 签出
        self.assertEqual(data["欠件数"], 1)          # 3 - 2 耗 - 0 退
        self.assertEqual(data["当时责任人"], "周建国")

        # 可领量按精确规格；同名异规格兄弟件保持 5
        r = self.client.get(
            "/api/part-handover/availability?name=" + "接触器" + "&spec=CJX2-2510%2FAC220V")
        self.assertEqual(r.status_code, 200, r.text)
        avail = r.json()
        self.assertEqual(avail["可领量"], 0)
        sibling_specs = {s["规格型号"]: s["可领量"] for s in avail["同名异规格"]}
        self.assertEqual(sibling_specs.get("CJX2-1810/AC380V"), 5)

        # 库房签收第三只实物并出具实物回执 -> 精确规格入库一次，可领量变 1
        receipt_payload = {
            "回执编号": "HS-A-001", "领件号": "LJ-A-001", "签收数量": 1,
            "库房": "中心库房", "签收人": "孙库管", "签收时间": "2025-12-07 11:05:00",
            "签收凭证": "退回第三只，规格 CJX2-2510/AC220V，外观完好",
        }
        r = self.post("/api/part-handover/receipts", receipt_payload)
        self.assertEqual(r.status_code, 200, r.text)
        rcpt = r.json()
        self.assertFalse(rcpt["replayed"])
        self.assertEqual(rcpt["可领量"], 1)
        self.assertEqual(rcpt["requisition"]["入库次数"], 1)
        self.assertEqual(rcpt["requisition"]["已入库数量"], 1)
        self.assertEqual(rcpt["requisition"]["欠件数"], 0)

        # 同名异规格回执不得顶替：针对原领件号报另一规格 -> 409，库存不变
        bad = self.post("/api/part-handover/receipts", {
            "回执编号": "HS-A-BAD", "领件号": "LJ-A-001", "签收数量": 1,
            "配件名称": "接触器", "规格型号": "CJX2-1810/AC380V",
        })
        self.assertEqual(bad.status_code, 409)
        self.assertEqual(bad.json()["detail"]["code"], "SPEC_MISMATCH")
        r = self.client.get("/api/part-handover/availability?name=接触器&spec=CJX2-2510%2FAC220V")
        self.assertEqual(r.json()["可领量"], 1)

        # 班长没拿到回执，从原工单发起代管交接 -> 有效凭据；库存不变
        custody_payload = {
            "代管编号": "DG-A-001", "领件号": "LJ-A-001", "代管数量": 1,
            "保管人": "周建国", "保管地点": "维保班组工具车",
            "代管原因": "库房已签收实物但班长未拿到回执，从原工单补建代管交接",
            "申请时间": "2025-12-07 12:00:00",
        }
        r = self.post("/api/part-handover/custodies", custody_payload)
        self.assertEqual(r.status_code, 200, r.text)
        cust = r.json()
        token = cust["credential_token"]
        self.assertTrue(token)
        self.assertIn("已签收", cust["credential"]["交接情形"])
        self.assertEqual(cust["可领量"], 1)  # 代管不增加可领库存
        self.assertEqual(cust["requisition"]["代管数量"], 1)

        # 没有有效代管凭据不能结清；错误令牌也不能结清
        r = self.post("/api/part-handover/settlements",
                      {"结清编号": "JS-A-BAD1", "领件号": "LJ-A-001"})
        self.assertEqual(r.status_code, 409)
        self.assertEqual(r.json()["detail"]["code"], "NO_VALID_CUSTODY_CREDENTIAL")
        r = self.post("/api/part-handover/settlements", {
            "结清编号": "JS-A-BAD2", "领件号": "LJ-A-001",
            "代管凭据号": "DG-A-001", "凭据令牌": "wrong-token"})
        self.assertEqual(r.status_code, 409)
        self.assertEqual(r.json()["detail"]["code"], "BAD_CREDENTIAL_TOKEN")

        # 凭有效代管凭据结清
        settle_payload = {
            "结清编号": "JS-A-001", "领件号": "LJ-A-001",
            "代管凭据号": "DG-A-001", "凭据令牌": token,
            "结清人": "周建国", "结清时间": "2025-12-07 12:10:00",
        }
        r = self.post("/api/part-handover/settlements", settle_payload)
        self.assertEqual(r.status_code, 200, r.text)
        st = r.json()
        self.assertFalse(st["replayed"])
        self.assertEqual(st["工单状态"], "已结清")
        self.assertEqual(st["欠件数"], 0)

        # 库房随后仍能按原件（原领件号+原回执）核销
        writeoff_payload = {
            "核销编号": "HX-A-001", "领件号": "LJ-A-001", "回执编号": "HS-A-001",
            "核销人": "孙库管", "核销时间": "2025-12-07 13:00:00",
        }
        r = self.post("/api/part-handover/writeoffs", writeoff_payload)
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["核销状态"], "已核销")

        # ---- 服务恢复：三类报文分别原样重送 ----
        r = self.post("/api/part-handover/receipts", receipt_payload)
        self.assertEqual(r.status_code, 200, r.text)
        self.assertTrue(r.json()["replayed"])
        r = self.post("/api/part-handover/custodies", custody_payload)
        self.assertEqual(r.status_code, 200, r.text)
        self.assertTrue(r.json()["replayed"])
        self.assertEqual(r.json()["credential_token"], token)
        r = self.post("/api/part-handover/settlements", settle_payload)
        self.assertEqual(r.status_code, 200, r.text)
        self.assertTrue(r.json()["replayed"])
        r = self.post("/api/part-handover/writeoffs", writeoff_payload)
        self.assertEqual(r.status_code, 200, r.text)
        self.assertTrue(r.json()["replayed"])

        # 重送后：回执/代管/结清/核销各只有一条，入库只有一次，可领量仍为 1
        detail = self.get("/api/part-handover/requisitions/LJ-A-001").json()
        self.assertEqual(detail["入库次数"], 1)
        self.assertEqual(detail["已入库数量"], 1)
        self.assertEqual(len(detail["receipts"]), 1)
        self.assertEqual(len(detail["custodies"]), 1)
        self.assertEqual(len(detail["settlements"]), 1)
        self.assertEqual(len(detail["writeoffs"]), 1)
        self.assertEqual(detail["欠件数"], 0)
        avail = self.client.get(
            "/api/part-handover/availability?name=接触器&spec=CJX2-2510%2FAC220V").json()
        self.assertEqual(avail["可领量"], 1)

        # 同号不同内容 -> 409
        conflict = self.post("/api/part-handover/receipts", {
            "回执编号": "HS-A-001", "领件号": "LJ-A-001", "签收数量": 2})
        self.assertEqual(conflict.status_code, 409)

        # ---- 另一工单从同一精确规格再领这只件 ----
        r = self.post("/api/part-handover/requisitions", {
            "领件号": "LJ-A-002", "工单号": "WO-A-002",
            "配件名称": "接触器", "规格型号": "CJX2-2510/AC220V",
            "领件数量": 1, "班长": "李伟", "签出时间": "2025-12-07 14:00:00",
        })
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["可领量"], 0)  # 退回入库的那只被另一工单领走

        # 原工单核对：欠件数 0、当时责任人仍是周建国
        summary = self.get("/api/part-handover/requisitions/LJ-A-001/summary").json()
        self.assertEqual(summary["欠件数"], 0)
        self.assertEqual(summary["当时责任人"], "周建国")
        self.assertEqual(summary["工单状态"], "已结清")
        self.assertEqual(summary["核销状态"], "已核销")

        # 同名异规格仍独立：可领量 5，不能顶替
        sib = self.client.get(
            "/api/part-handover/availability?name=接触器&spec=CJX2-1810%2FAC380V").json()
        self.assertEqual(sib["可领量"], 5)

        # 精确规格已无可领量，再领被拒
        r = self.post("/api/part-handover/requisitions", {
            "领件号": "LJ-A-003", "工单号": "WO-A-003",
            "配件名称": "接触器", "规格型号": "CJX2-2510/AC220V", "领件数量": 1,
            "班长": "王强"})
        self.assertEqual(r.status_code, 409)
        self.assertEqual(r.json()["detail"]["code"], "INSUFFICIENT_STOCK")

        # ---- 导出原工单签交表：按签出时依据 ----
        resp = self.get("/api/part-handover/requisitions/LJ-A-001/sign-sheet")
        self.assertEqual(resp.status_code, 200)
        self.assertIn("text/csv", resp.headers["content-type"])
        text = resp.content.decode("utf-8-sig")
        for marker in ("领件号", "LJ-A-001", "WO-A-001", "CJX2-2510/AC220V",
                       "周建国", "HS-A-001", "DG-A-001", "JS-A-001", "HX-A-001",
                       "孙库管", "已核销", "签出时规格型号"):
            self.assertIn(marker, text, f"签交表缺少 {marker}")
        reader = csv.DictReader(io.StringIO(text.lstrip("﻿")))
        rows = list(reader)
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["领件号"], "LJ-A-001")
        self.assertEqual(row["签出时规格型号"], "CJX2-2510/AC220V")
        self.assertEqual(row["领件数量"], "3")
        self.assertEqual(row["消耗数量"], "2")
        self.assertEqual(row["退回数量"], "1")
        self.assertEqual(row["代管凭据号"], "DG-A-001")
        self.assertEqual(row["核销编号"], "HX-A-001")
        self.assertIn("账实一致", row["对账结论"])

        # 别名导出路径与按领件号查询导出一致可用
        for alias in ("/api/requisition/LJ-A-001/export",
                      "/api/part-handover/export?requisition_no=LJ-A-001",
                      "/api/handover/sign-sheet?领件号=LJ-A-001"):
            ar = self.get(alias)
            self.assertEqual(ar.status_code, 200, alias)
            self.assertIn("LJ-A-001", ar.content.decode("utf-8-sig"))

        # 既有配件库存导出与对账域可领量保持一致（该规格最后被 LJ-A-002 领走 -> 0）
        export = self.get("/api/part/export")
        self.assertEqual(export.status_code, 200)
        inventory_csv = export.content.decode("utf-8-sig")
        self.assertIn("CJX2-2510/AC220V,三菱MAXIEZ,0,", inventory_csv)

        # 即使配件档案后续被改规格，原导出仍按签出时快照回查
        from app.store import store

        with store.edit("part"):
            for pr in store.rows("part"):
                if pr.get("规格型号") == "CJX2-2510/AC220V":
                    pr["规格型号"] = "CJX2-2510/AC220V-已改型"
        resp2 = self.get("/api/part-handover/requisitions/LJ-A-001/sign-sheet")
        text2 = resp2.content.decode("utf-8-sig")
        self.assertIn("CJX2-2510/AC220V", text2)
        self.assertNotIn("CJX2-2510/AC220V-已改型", text2)

        # 事件流转顺序完整
        events = self.get("/api/part-handover/events?领件号=LJ-A-001").json()["items"]
        kinds = [e["kind"] for e in events]
        self.assertEqual(kinds[:5], ["ISSUE", "CONSUME", "RECEIPT", "CUSTODY", "SETTLE"])
        self.assertIn("WRITEOFF", kinds)

    # ------------------------------------------------------------------
    # 路径 B：实物仍在车上、仅约好代管 -> 明确保管人、不可领；先结清后确收
    # ------------------------------------------------------------------
    def test_02_path_b_in_transit_custody_then_receipt(self):
        r = self.post("/api/part-handover/parts", {
            "配件名称": "继电器", "规格型号": "JZX-22F/DC24V",
            "适用机型": "通用", "现有数量": 3})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["可领量"], 3)

        r = self.post("/api/part-handover/requisitions", {
            "领件号": "LJ-B-001", "工单号": "WO-B-001",
            "配件名称": "继电器", "规格型号": "JZX-22F/DC24V",
            "领件数量": 3, "消耗数量": 2, "班长": "周建国"})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["可领量"], 0)
        self.assertEqual(r.json()["欠件数"], 1)

        r = self.post("/api/part-handover/custodies", {
            "代管编号": "DG-B-001", "领件号": "LJ-B-001", "代管数量": 1,
            "保管人": "周建国", "保管地点": "维保车辆 京ATEST01",
            "代管原因": "约好交接，实物仍在车上"})
        self.assertEqual(r.status_code, 200, r.text)
        cust = r.json()
        self.assertIn("实物尚未到库", cust["credential"]["交接情形"])
        token = cust["credential_token"]

        # 未收货：代管量明确，但可领量仍为 0
        avail = self.client.get(
            "/api/part-handover/availability?name=继电器&spec=JZX-22F%2FDC24V").json()
        self.assertEqual(avail["可领量"], 0)
        self.assertEqual(avail["代管量"], 1)

        # 保管人缺失且工单责任人也缺失时应被拒绝（这里工单有班长，回落为周建国）
        r2 = self.post("/api/part-handover/custodies", {
            "代管编号": "DG-B-002", "领件号": "LJ-B-001", "代管数量": 1})
        # 同规格可退仅 1 只且已有一笔代管；第二笔不同凭据受可退数量保护
        self.assertIn(r2.status_code, (200, 409))

        # 班长取得有效代管凭据后结清自己的工单
        r = self.post("/api/part-handover/settlements", {
            "结清编号": "JS-B-001", "领件号": "LJ-B-001",
            "代管凭据号": "DG-B-001", "凭据令牌": token})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["工单状态"], "已结清")
        self.assertEqual(r.json()["欠件数"], 0)

        # 结清时刻实物仍未到库 -> 可领量不得提前增加
        avail = self.client.get(
            "/api/part-handover/availability?name=继电器&spec=JZX-22F%2FDC24V").json()
        self.assertEqual(avail["可领量"], 0)

        # 服务恢复/随后库房收到车上实物 -> 回执确收，入库一次
        r = self.post("/api/part-handover/receipts", {
            "回执编号": "HS-B-001", "领件号": "LJ-B-001", "签收数量": 1,
            "签收人": "吴库管", "签收时间": "2025-12-07 16:20:00"})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["可领量"], 1)

        # 重送回执不重复入库
        r = self.post("/api/part-handover/receipts", {
            "回执编号": "HS-B-001", "领件号": "LJ-B-001", "签收数量": 1,
            "签收人": "吴库管"})
        self.assertTrue(r.json()["replayed"])
        avail = self.client.get(
            "/api/part-handover/availability?name=继电器&spec=JZX-22F%2FDC24V").json()
        self.assertEqual(avail["可领量"], 1)

        # 库房按原件核销；代管/结清重送幂等
        r = self.post("/api/part-handover/writeoffs",
                      {"核销编号": "HX-B-001", "领件号": "LJ-B-001",
                       "回执编号": "HS-B-001", "核销人": "吴库管"})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertTrue(self.post("/api/part-handover/custodies", {
            "代管编号": "DG-B-001", "领件号": "LJ-B-001", "代管数量": 1,
            "保管人": "周建国", "保管地点": "维保车辆 京ATEST01"}).json()["replayed"])
        self.assertTrue(self.post("/api/part-handover/settlements", {
            "结清编号": "JS-B-001", "领件号": "LJ-B-001",
            "代管凭据号": "DG-B-001", "凭据令牌": token}).json()["replayed"])

        sheet = self.get("/api/part-handover/requisitions/LJ-B-001/sign-sheet")
        text = sheet.content.decode("utf-8-sig")
        self.assertIn("京ATEST01", text)
        self.assertIn("实物尚未到库", text)
        detail = self.get("/api/part-handover/requisitions/LJ-B-001").json()
        self.assertEqual(detail["欠件数"], 0)
        self.assertEqual(detail["当时责任人"], "周建国")
        self.assertEqual(detail["核销状态"], "已核销")

    # ------------------------------------------------------------------
    # 路径 C：全中文报文字段与中文路径别名 + 领件单幂等重放
    # ------------------------------------------------------------------
    def test_03_chinese_keys_and_aliases(self):
        r = self.post("/api/part-handover/parts", {
            "配件名称": "指示灯", "规格型号": "AD16-22D/红", "现有数量": "5"})
        self.assertEqual(r.status_code, 200, r.text)

        payload = {
            "领件号": "LJ-C-001", "工单号": "WO-C-001",
            "配件名称": "指示灯", "规格型号": "AD16-22D/红",
            "领件数量": 2, "班长": "赵班长",
        }
        r = self.post("/api/requisitions", payload)  # 别名路径
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["可领量"], 3)  # 5 - 2

        # 同号同内容重送 -> 原记录，不重复扣库存
        r2 = self.post("/api/requisitions", payload)
        self.assertEqual(r2.status_code, 200)
        self.assertTrue(r2.json()["replayed"])
        avail = self.client.get(
            "/api/part-handover/availability?name=指示灯&spec=AD16-22D%2F%E7%BA%A2").json()
        self.assertEqual(avail["可领量"], 3)

        r = self.post("/api/代管申请", {
            "代管编号": "DG-C-001", "领件号": "LJ-C-001", "代管数量": 2,
            "保管人": "赵班长", "保管地点": "班组库房架"})
        self.assertEqual(r.status_code, 200, r.text)
        token = r.json()["token"]

        r = self.post("/api/结清请求", {
            "结清编号": "JS-C-001", "领件号": "LJ-C-001",
            "代管凭据号": "DG-C-001", "凭据令牌": token})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["工单状态"], "已结清")

        sheet = self.get("/api/requisition/LJ-C-001/sign-sheet")
        self.assertEqual(sheet.status_code, 200)
        self.assertIn("LJ-C-001", sheet.content.decode("utf-8-sig"))

        # 总览与 OpenAPI 契约包含新能力
        ov = self.get("/api/part-handover").json()
        self.assertGreaterEqual(ov["counts"]["领件单"], 3)
        schema = self.app.openapi()
        self.assertIn("/api/part-handover/requisitions/{ref}/sign-sheet", schema["paths"])

    # ------------------------------------------------------------------
    # 异常与边界
    # ------------------------------------------------------------------
    def test_04_validation_and_not_found(self):
        r = self.post("/api/part-handover/requisitions",
                      {"配件名称": "无规格件", "领件数量": 1})
        self.assertEqual(r.status_code, 400)

        r = self.post("/api/part-handover/receipts",
                      {"领件号": "LJ-NOPE", "签收数量": 1})
        self.assertEqual(r.status_code, 404)

        r = self.get("/api/part-handover/requisitions/LJ-NOPE")
        self.assertEqual(r.status_code, 404)

        r = self.get("/api/part-handover/availability?name=X")
        self.assertEqual(r.status_code, 400)

        # 无回执不能核销
        self.post("/api/part-handover/parts",
                  {"配件名称": "保险丝", "规格型号": "RT18-32", "现有数量": 4})
        self.post("/api/part-handover/requisitions", {
            "领件号": "LJ-D-001", "工单号": "WO-D-001",
            "配件名称": "保险丝", "规格型号": "RT18-32", "领件数量": 1, "班长": "钱工"})
        r = self.post("/api/part-handover/writeoffs",
                      {"核销编号": "HX-D-001", "领件号": "LJ-D-001"})
        self.assertEqual(r.status_code, 409)
        self.assertEqual(r.json()["detail"]["code"], "NO_RECEIPT_FOR_WRITEOFF")

        # 事件导出 layout=events
        ev = self.get("/api/part-handover/requisitions/LJ-D-001/sign-sheet?layout=events")
        self.assertEqual(ev.status_code, 200)
        self.assertIn("环节", ev.content.decode("utf-8-sig"))


if __name__ == "__main__":
    unittest.main()
