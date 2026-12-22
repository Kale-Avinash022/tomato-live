from fastapi import APIRouter, Header, Request

from ..services import payments

router = APIRouter(prefix="/api/payments", tags=["payments"])


@router.post(
    "/webhook",
    summary="Payment provider webhook (HMAC-SHA256 signed)",
    description='Header `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`. '
                'Body: `{"id","type":"payment.succeeded","data":{"order_id","amount"}}`. '
                "Forged or stale signatures get 401; a repeated event id is acknowledged but changes nothing.",
)
async def webhook(request: Request, x_signature: str | None = Header(default=None, alias="X-Signature")):
    raw = await request.body()          # the signature covers the exact bytes, so never re-serialise
    payments.verify_signature(x_signature, raw)
    return await payments.process_event(raw)
