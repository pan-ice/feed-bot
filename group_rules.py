"""逐群规则及安静时段的校验和计算。"""

from datetime import datetime, time
from typing import Any, Collection, Dict, Tuple

import re

from pydantic import BaseModel, ConfigDict, Field, field_validator

from .config import BotAttrConfig, MAX_SAFE_INTEGER, MAX_SIGN_BASE_POINTS, SignConfig

QUIET_HOURS_PATTERN = re.compile(r"([01]?\d|2[0-3]):([0-5]\d)\s*-\s*([01]?\d|2[0-3]):([0-5]\d)", re.ASCII)


def _parse_quiet_hours(value: str) -> Tuple[time, time] | None:
    period = value.strip()
    if not period:
        return None
    match = QUIET_HOURS_PATTERN.fullmatch(period)
    if match is None:
        raise ValueError("安静时段须为有效的 24 小时时间，例如 23:00-08:00；留空表示不限。")
    start_hour, start_minute, end_hour, end_minute = map(int, match.groups())
    return time(start_hour, start_minute), time(end_hour, end_minute)


def validate_quiet_hours(value: str) -> str:
    _parse_quiet_hours(value)
    return value.strip()


def quiet_hours_status(value: str, now: datetime | None = None) -> Tuple[bool, bool]:
    """返回是否设置了有效时段及当前是否在该时段内，包含起点、不含终点。"""
    period = _parse_quiet_hours(value)
    if period is None or period[0] == period[1]:
        return False, False
    start, end = period
    current = (now if now is not None else datetime.now()).time()
    if start < end:
        return True, start <= current < end
    return True, current >= start or current < end


def in_quiet_hours(value: str, now: datetime | None = None) -> bool:
    return quiet_hours_status(value, now)[1]


class GroupRuleOverrides(BaseModel):
    """None 表示继承全局；0 和空时段可以作为群内规则。"""

    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)

    base_points: int | None = Field(default=None, ge=0, le=MAX_SIGN_BASE_POINTS)
    consecutive_bonus: int | None = Field(default=None, ge=0, le=MAX_SAFE_INTEGER)
    max_sign_points: int | None = Field(default=None, ge=0, le=MAX_SAFE_INTEGER)
    initial_satiety: float | None = Field(default=None, ge=0, le=100)
    satiety_decay_rate: float | None = Field(default=None, ge=0)
    seek_feed_threshold: float | None = Field(default=None, ge=0, le=100)
    seek_feed_cooldown: float | None = Field(default=None, ge=0)
    quiet_hours: str | None = Field(default=None, max_length=64)
    mute_commands: bool | None = None

    @field_validator("quiet_hours")
    @classmethod
    def _validate_period(cls, value: str | None) -> str | None:
        return validate_quiet_hours(value) if value is not None else None

    def _for_fields(self, fields: Collection[str]) -> Dict[str, Any]:
        return {name: value for name, value in self.model_dump(exclude_none=True).items() if name in fields}

    def apply_sign(self, defaults: SignConfig) -> SignConfig:
        return defaults.model_copy(update=self._for_fields(SignConfig.model_fields))

    def apply_bot_attr(self, defaults: BotAttrConfig) -> BotAttrConfig:
        return defaults.model_copy(update=self._for_fields(BotAttrConfig.model_fields))
