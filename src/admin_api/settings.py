from functools import lru_cache
from typing import Annotated, Literal
from pydantic import Field
from pydantic_settings import BaseSettings

import os


class Settings(BaseSettings):
    cors_regex: str = r"^(https://((?!-)[A-Za-z0-9-]{1,63}(?!<-)\.)+grnoc\.iu\.edu)$"
    root_path: str = ""
    db_url: str = ""
    kube_release_namespace: str = os.getenv("METRANOVA_KUBE_RELEASE_NAMESPACE", "metranova-test")
    kube_release_name: str = os.getenv("METRANOVA_KUBE_RELEASE_NAME", "metranova")
    telegraf_binary_path: str = os.getenv("METRANOVA_TELEGRAF_BINARY", "/usr/bin/telegraf")
    telegraf_config_dir: str = "/etc/telegraf/telegraf.d"
    telegraf_config_gid: Annotated[int, Field(ge=0)] | Literal["auto"] | None = None
    telegraf_version: str = ""
    telegraf_base_config_path: str = ""
    telegraf_validation_timeout_seconds: int = Field(default=120, gt=0)


@lru_cache()
def get_settings() -> Settings:
    return Settings()
