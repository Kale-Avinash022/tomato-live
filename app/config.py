"""All runtime configuration, read from environment variables."""
import os
from dotenv import load_dotenv

load_dotenv()


def _int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def _float(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


def _bool(name: str, default: bool) -> bool:
    return os.getenv(name, str(default)).strip().lower() in ("1", "true", "yes", "on")


class Settings:
    def __init__(self) -> None:
        self.database_url = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/tomato")
        self.redis_url = os.getenv("REDIS_URL", "redis://localhost:6379/0")
        self.db_pool_max = _int("DB_POOL_MAX", 20)

        # Auth
        self.jwt_secret = os.getenv("JWT_SECRET", "dev-only-change-me-please-0123456789")
        self.jwt_ttl_seconds = _int("JWT_TTL_SECONDS", 7 * 24 * 3600)
        self.admin_email = os.getenv("ADMIN_EMAIL", "admin@tomato.test")
        self.admin_password = os.getenv("ADMIN_PASSWORD", "admin-change-me")

        # Payments
        self.webhook_secret = os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
        self.webhook_tolerance_s = _int("WEBHOOK_TOLERANCE_SECONDS", 300)

        # Test hooks
        self.enable_eval_hooks = _bool("ENABLE_EVAL_HOOKS", False)

        # Dispatch
        self.offer_ttl_s = _int("OFFER_TTL_SECONDS", 30)
        self.offline_after_s = _int("RIDER_OFFLINE_AFTER_SECONDS", 60)
        self.dispatch_radius_m = _int("DISPATCH_RADIUS_METERS", 5000)
        self.dispatch_max_radius_m = _int("DISPATCH_MAX_RADIUS_METERS", 12000)
        self.dispatch_workers = _int("DISPATCH_WORKERS", 4)
        self.dispatch_retry_s = _float("DISPATCH_RETRY_SECONDS", 2.0)
        self.retry_same_rider_after_s = _int("RETRY_SAME_RIDER_AFTER_SECONDS", 90)
        self.sweep_interval_s = _float("SWEEP_INTERVAL_SECONDS", 1.0)
        self.batching_enabled = _bool("BATCHING_ENABLED", True)
        self.batch_pickup_m = _int("BATCH_PICKUP_METERS", 150)
        self.batch_drop_m = _int("BATCH_DROP_METERS", 2500)
        self.location_flush_interval_s = _float("LOCATION_FLUSH_INTERVAL_SECONDS", 10.0)

        # ETA model
        self.rider_speed_kmh = _float("RIDER_SPEED_KMH", 22.0)
        self.road_factor = _float("ROAD_FACTOR", 1.35)
        self.prep_estimate_s = _int("PREP_ESTIMATE_SECONDS", 900)
        self.handover_s = _int("HANDOVER_SECONDS", 120)

        # Delay thresholds (seconds in a stage before we call the order delayed)
        self.sla_payment_s = _int("SLA_PAYMENT_SECONDS", 300)
        self.sla_prep_s = _int("SLA_PREP_SECONDS", 1200)
        self.sla_assign_s = _int("SLA_ASSIGN_SECONDS", 120)
        self.sla_pickup_s = _int("SLA_PICKUP_SECONDS", 600)
        self.sla_transit_slack_s = _int("SLA_TRANSIT_SLACK_SECONDS", 600)

        # Rate limiting (requests per minute, per user unless noted)
        self.rl_orders = _int("RATE_LIMIT_ORDERS_PER_MIN", 600)
        self.rl_location = _int("RATE_LIMIT_LOCATION_PER_MIN", 300)
        self.rl_auth_ip = _int("RATE_LIMIT_AUTH_PER_MIN_PER_IP", 60)
        self.rl_support = _int("RATE_LIMIT_SUPPORT_PER_MIN", 30)

        # Optional LLM for support (any OpenAI-compatible chat-completions API)
        self.llm_base_url = os.getenv("LLM_BASE_URL", "https://api.openai.com/v1")
        self.llm_api_key = os.getenv("LLM_API_KEY", "")
        self.llm_model = os.getenv("LLM_MODEL", "gpt-4o-mini")


settings = Settings()
