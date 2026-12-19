"""Massive 采集配置，只从环境或未跟踪的 .env 读取密钥。"""

from pathlib import Path

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class MassiveSettings(BaseSettings):
    """行情服务配置，日更与手工回补共用。"""

    model_config = SettingsConfigDict(env_file=Path(__file__).resolve().parents[1] / ".env", extra="ignore")
    massive_api_key: SecretStr = SecretStr("")
    massive_base_url: str = "https://api.massive.com"
