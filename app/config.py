"""Every tunable setting, read from environment variables (see .env.example)."""

from functools import lru_cache

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(extra="ignore")

    # MongoDB
    mongo_uri: str = "mongodb://mongo:27017/?replicaSet=rs0"
    mongo_db: str = "scheduler"
    mongo_server_selection_timeout_ms: int = Field(5000, gt=0)
    mongo_startup_timeout_seconds: float = Field(60.0, gt=0)

    # Leases and heartbeats
    lease_seconds: float = Field(30.0, gt=0)
    heartbeat_seconds: float = Field(10.0, gt=0)

    # Retries: delay = min(cap, base * 2^(N-1)) * U(jitter_min, 1.0)
    backoff_base_seconds: float = Field(2.0, gt=0)
    backoff_cap_seconds: float = Field(300.0, gt=0)
    # Lowest fraction of the delay that jitter can produce. 0.5 = 50%-100% (default); 1.0 = no jitter.
    backoff_jitter_min: float = Field(0.5, ge=0, le=1)

    # Worker loop pacing
    idle_poll_min_seconds: float = Field(0.2, ge=0)
    idle_poll_max_seconds: float = Field(1.0, gt=0)
    maintenance_interval_seconds: float = Field(1.0, gt=0)
    cron_interval_seconds: float = Field(1.0, gt=0)
    shutdown_grace_seconds: float = Field(25.0, ge=0)
    repair_grace_seconds: float = Field(5.0, ge=0)

    # Job defaults
    default_timeout_seconds: int = Field(300, gt=0)
    default_max_attempts: int = Field(3, ge=1, le=10)

    worker_id: str | None = None
    # Test-only hook for the R6 experiment: pause after the scheduler_state write, before commit.
    test_pause_before_commit_seconds: float = Field(0.0, ge=0)
    log_level: str = "INFO"

    # Demo tenants (non-secret fixtures; see README)
    demo_key_alpha: str = "dk_alpha_7f3a9c2e51b84d60"
    demo_key_beta: str = "dk_beta_2c81e4f90a6d3b17"
    demo_key_gamma: str = "dk_gamma_94b0d6a3e7c25f18"

    @model_validator(mode="after")
    def _check_consistency(self) -> "Settings":
        if self.heartbeat_seconds >= self.lease_seconds:
            raise ValueError("HEARTBEAT_SECONDS must be shorter than LEASE_SECONDS")
        if self.idle_poll_min_seconds > self.idle_poll_max_seconds:
            raise ValueError("IDLE_POLL_MIN_SECONDS must be <= IDLE_POLL_MAX_SECONDS")
        return self


@lru_cache
def get_settings() -> Settings:
    return Settings()
