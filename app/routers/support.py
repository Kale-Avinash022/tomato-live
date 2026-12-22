from fastapi import APIRouter, Depends

from ..config import settings
from ..infra import infra
from ..ratelimit import rate_limit
from ..schemas import SupportIn
from ..security import Principal, current_principal, require_roles
from ..services import support

router = APIRouter(tags=["support"])


@router.post("/api/support/ask", summary="Ask 'where is my order?' / 'why is it late?'. Answers come from tool calls on real data")
async def ask(body: SupportIn, p: Principal = Depends(current_principal), _rl=Depends(rate_limit("support", lambda: settings.rl_support))):
    return await support.ask(body.question, body.order_id, p)


@router.get("/api/ops/delays", summary="Ops: classify every active order's delay reason and aggregate")
async def delays(p: Principal = Depends(require_roles("admin"))):
    rows = await infra.pool.fetch("SELECT * FROM orders WHERE status NOT IN ('DELIVERED','CANCELLED') ORDER BY created_at LIMIT 1000")
    counts: dict[str, int] = {}
    late = []
    for r in rows:
        c = await support.classify_row(r)
        counts[c["reason"]] = counts.get(c["reason"], 0) + 1
        if c["is_delayed"]:
            late.append({"order_id": str(r["id"]), "status": r["status"], "reason": c["reason"], "evidence": c["evidence"]})
    if rows:
        await infra.pool.executemany("UPDATE orders SET delay_reason=$2 WHERE id=$1",
                                     [(r["id"], (await support.classify_row(r))["reason"]) for r in rows])
    return {"active_orders": len(rows), "by_reason": counts, "delayed": late}
