from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql+asyncpg://postgres@/tomato?host=/tmp"
    redis_url: str = "redis://localhost:6379/0"

    jwt_secret: str = "dev-only-secret-change-me-0123456789abcdef"
    jwt_ttl_seconds: int = 7 * 24 * 3600

    webhook_secret: str = "whsec_aiopen_r2_test"
    webhook_tolerance_seconds: int = 300

    enable_eval: bool = False
    admin_api_key: str | None = None
    run_workers: bool = True

    offer_ttl_seconds: float = 30.0
    rider_offline_seconds: float = 60.0
    dispatch_radius_km: float = 5.0
    dispatch_max_radius_km: float = 10.0
    dispatch_retry_seconds: float = 2.0
    dispatch_concurrency: int = 8
    default_speed_kmh: float = 20.0
    prep_buffer_minutes: float = 2.0

    batching_enabled: bool = True
    batch_pickup_radius_km: float = 0.5
    batch_max_detour_km: float = 2.0

    rate_limit_per_minute: int = 5000

    anthropic_api_key: str | None = None
    llm_model: str = "claude-haiku-5-5"


@lru_cache
def get_settings() -> Settings:
    return Settings()
