# 电梯安全监察调度服务

接收电梯档案、维保计划与故障处置请求，分配可过期的安全监察租约并核对回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 配件领退交接与工单结清对账

`part` 模块的 `GET /api/part/export` 仍负责导出配件库存；新增的「按一次维保工单
向库房交接领退并结清」对账能力在 `app/part_handover.py`，以**领件号**为同一关联键，
库房与维保计划凭它继续办理。持久化在 `backend/runtime/part_handover.sqlite3`
（可用环境变量 `PART_HANDOVER_DB` 覆盖），写操作均为单事务。

典型情景（同一规格领 3 只、耗 2 只、第三只退回）：

```sh
# 1) 原工单签出（名称+规格按签出时快照登记，精确匹配可领量；同名异规格相互独立）
curl -X POST http://127.0.0.1:8000/api/part-handover/requisitions \
  -H 'Content-Type: application/json' \
  -d '{"领件号":"LJ-001","工单号":"WO-001","配件名称":"接触器","规格型号":"CJX2-2510/AC220V","领件数量":3,"消耗数量":2,"班长":"周建国"}'

# 2) 库房签收退回实物并出具回执：同一回执只入库一次，可领量 +1
curl -X POST http://127.0.0.1:8000/api/part-handover/receipts \
  -H 'Content-Type: application/json' \
  -d '{"回执编号":"HS-001","领件号":"LJ-001","签收数量":1,"签收人":"孙库管"}'

# 3) 班长未拿到回执时从原工单发起代管交接，取得有效代管凭据（含 token）；
#    实物未到库时必须明确保管人，代管量不计入可领库存
curl -X POST http://127.0.0.1:8000/api/part-handover/custodies \
  -H 'Content-Type: application/json' \
  -d '{"代管编号":"DG-001","领件号":"LJ-001","代管数量":1,"保管人":"周建国","保管地点":"工具车"}'

# 4) 班长凭有效代管凭据结清原工单（无凭据/令牌不符返回 409）
curl -X POST http://127.0.0.1:8000/api/part-handover/settlements \
  -H 'Content-Type: application/json' \
  -d '{"结清编号":"JS-001","领件号":"LJ-001","代管凭据号":"DG-001","凭据令牌":"<token>"}'

# 5) 库房随后按原领件号与原回执核销（不再次移动库存）
curl -X POST http://127.0.0.1:8000/api/part-handover/writeoffs \
  -H 'Content-Type: application/json' \
  -d '{"核销编号":"HX-001","领件号":"LJ-001","回执编号":"HS-001","核销人":"孙库管"}'

# 6) 导出原工单签交表（CSV，含签出依据快照、各环节编号/签字/状态与对账结论）
curl -OJ http://127.0.0.1:8000/api/part-handover/requisitions/LJ-001/sign-sheet

# 7) 核对精确规格可领量、原工单欠件数与当时责任人
curl 'http://127.0.0.1:8000/api/part-handover/availability?name=接触器&spec=CJX2-2510%2FAC220V'
curl http://127.0.0.1:8000/api/part-handover/requisitions/LJ-001/summary
```

服务恢复后将实物回执、代管申请、结清请求（及核销）按**原业务编号**原样重送，
接口幂等返回原记录（`replayed: true`），不产生第二次入库、重复代管或重复结清。
另一工单可从同一精确规格再领；可领量只包含库房确收入库的数量，代管中的实物
不可领。回执规格与签出快照不一致（同名异规格）返回 409 `SPEC_MISMATCH`，
不能顶替本次实物；签交表始终按签出时依据回查，配件档案后续改名/改规格不影响
原导出。

主要路径别名：`/api/part-handover/*`（规范）、`/api/part_handover/*`（下划线）、
`/api/parts/*`、`/api/part/handover/*`、`/api/handover/*`、`/api/requisitions/*`、
`/api/requisition/{领件号}/*`，以及中文路径 `/api/实物回执`、`/api/代管申请`、
`/api/结清请求`、`/api/库房核销`、`/api/对账/签交表`。情景契约测试见
`backend/tests/test_part_handover.py`（`make test` 一并运行）。
