"""投喂插件 — 配置模型。"""

from __future__ import annotations

from typing import List, Tuple

from maibot_sdk import Field, PluginConfigBase
from pydantic import AliasChoices

LEGACY_SIGN_CAP_KEY = "max_consecutive_bonus"
MAX_SAFE_INTEGER = 9_007_199_254_740_991
# 限制持久化覆盖值，避免超大整数在 SQLite 积分运算中溢出。
MAX_SIGN_BASE_POINTS = 1_000_000


class PluginSectionConfig(PluginConfigBase):
    """插件基础配置。"""

    __ui_label__ = "插件基础"
    __ui_icon__ = "package"
    __ui_order__ = 0

    enabled: bool = Field(
        default=True,
        description="关闭后需到 MaiBot 插件管理重新启用",
        json_schema_extra={"label": "启用投喂插件"},
    )
    config_version: str = Field(
        default="1.7.0",
        description="随插件版本自动更新，不需要手动修改",
        json_schema_extra={"label": "配置版本", "disabled": True},
    )


class AdminConfig(PluginConfigBase):
    """管理员配置。"""

    __ui_label__ = "机器人管理员"
    __ui_icon__ = "shield"
    __ui_order__ = 1

    admin_users: List[str] = Field(
        default_factory=list,
        description="有权在 QQ 使用机器人管理员指令的账号，不用于 WebUI 登录",
        json_schema_extra={"label": "机器人管理员 QQ 号"},
    )


class SignConfig(PluginConfigBase):
    """签到配置。旧上限键优先于 SDK 补入的新默认值，保存时只使用新键。"""

    __ui_label__ = "签到"
    __ui_icon__ = "calendar-check"
    __ui_order__ = 2

    base_points: int = Field(
        default=10,
        description="每次签到的默认基础积分。若有 QQ 管理指令设定的覆盖值，则覆盖值优先",
        json_schema_extra={"label": "默认签到基础积分"},
    )
    consecutive_bonus: int = Field(
        default=5,
        description="每多连续签到一天，额外奖励增加的积分",
        json_schema_extra={"label": "连续签到每日递增"},
    )
    max_sign_points: int = Field(
        default=50,
        ge=0,
        le=MAX_SAFE_INTEGER,
        validation_alias=AliasChoices(LEGACY_SIGN_CAP_KEY, "max_sign_points"),
        description="单次签到发放的总积分上限，包含基础积分和连续奖励；0 表示签到不发积分",
        json_schema_extra={"label": "单次签到积分上限"},
    )

    def reward(self, consecutive_days: int) -> Tuple[int, int]:
        """返回实际发放的基础分和连续奖励。"""
        total = min(self.base_points + (consecutive_days - 1) * self.consecutive_bonus, self.max_sign_points)
        base = min(self.base_points, self.max_sign_points)
        return base, total - base


class BotAttrConfig(PluginConfigBase):
    """Bot属性配置。"""

    __ui_label__ = "饱食度与求投喂"
    __ui_icon__ = "heart"
    __ui_order__ = 3

    initial_satiety: float = Field(
        default=80.0,
        description="群首次初始化时的饱食度（0–100），不会重置已有群的饱食度",
        json_schema_extra={"label": "初始饱食度"},
    )
    satiety_decay_rate: float = Field(
        default=0.5,
        description="饱食度每小时衰减量",
        json_schema_extra={"label": "每小时衰减量"},
    )
    seek_feed_threshold: float = Field(
        default=30.0,
        description="群饱食度低于此值时可触发求投喂",
        json_schema_extra={"label": "求投喂阈值"},
    )
    seek_feed_cooldown: float = Field(
        default=7200.0,
        description="同一群两次求投喂消息之间至少间隔的秒数（7200 秒为 2 小时）",
        json_schema_extra={"label": "求投喂冷却时间（秒）"},
    )
    quiet_hours: str = Field(
        default="23:00-08:00",
        description="各群默认使用的安静时段，期间不主动求投喂。按宿主时间，可跨午夜（如 23:00-08:00），留空不限",
        json_schema_extra={"label": "全局安静时段"},
    )
    mute_commands: bool = Field(
        default=False,
        description="未单独设置的群在各自安静时段内不回复、不执行任何投喂指令（含管理员指令）；私聊不受影响",
        json_schema_extra={"label": "全局指令静默"},
    )
    seek_feed_messages: List[str] = Field(
        default_factory=lambda: [
            "呜呜...好饿好饿...有没有人投喂我呀？🥺",
            "肚子咕咕叫了...能投喂我一些吃的吗？😢",
            "有点想吃东西了...有人愿意投喂我吗？🥺",
            "虽然还不算太饿，但如果有人投喂我就好了~",
            "好想吃东西呀...谁来投喂我一下嘛~",
        ],
        description="未使用模型生成时，从这些求投喂文案中随机选取一条",
        json_schema_extra={"label": "求投喂文案"},
    )


class GroupAdminEntry(PluginConfigBase):
    """单个群的授权配置。"""

    __ui_label__ = "群配置"
    __ui_icon__ = "users"
    __ui_order__ = 0

    group_id: str = Field(default="", description="要首次启用投喂的群号", json_schema_extra={"label": "群号"})
    admin_users: str = Field(
        default="",
        description="该群初始管理员的 QQ 号，多个用逗号、空格或竖线分隔",
        json_schema_extra={"label": "初始群管理员 QQ 号"},
    )

    def gid(self) -> str:
        """返回清理后的群号。"""
        return self.group_id.strip()

    def admin_list(self) -> List[str]:
        """返回解析后的管理员QQ列表。"""
        return self.admin_users.replace(",", " ").replace("，", " ").replace("|", " ").split()


class FilterConfig(PluginConfigBase):
    """群权限与初始化配置。"""

    __ui_label__ = "群权限与初始化"
    __ui_icon__ = "filter"
    __ui_order__ = 4

    qq_admin_management: bool = Field(
        default=False,
        description="开启后，已授权且未单独设置的 QQ 群允许群主和管理员管理本群投喂；不授予全局或跨群权限",
        json_schema_extra={"label": "全局默认允许 QQ 群主和管理员管理投喂"},
    )
    group_admins: List[GroupAdminEntry] = Field(
        default_factory=list,
        description="仅首次启用登记的群。已启用群以数据库授权为准，应在投喂管理页中修改",
        json_schema_extra={"label": "首次启用的群及管理员"},
    )


class LLMConfig(PluginConfigBase):
    """LLM回复配置。"""

    __ui_label__ = "模型回复"
    __ui_icon__ = "brain"
    __ui_order__ = 5

    enabled: bool = Field(
        default=True,
        description="用模型生成投喂回复和求投喂消息",
        json_schema_extra={"label": "启用模型生成"},
    )
    model: str = Field(
        default="replyer",
        description="填写 MaiBot 的模型任务名，留空使用 replyer",
        json_schema_extra={"label": "模型任务名"},
    )
    temperature: float = Field(
        default=0.8,
        description="生成随机程度（0–2），越高越多样",
        json_schema_extra={"label": "生成温度"},
    )
    max_tokens: int = Field(
        default=300,
        description="每次生成允许的最大词元数，含推理词元",
        json_schema_extra={"label": "最大词元数"},
    )
    fallback_reply: str = Field(
        default="谢谢你投喂我！好开心~",
        description="未启用模型或模型无法生成时，对投喂的固定回复",
        json_schema_extra={"label": "固定投喂回复"},
    )

    @property
    def effective_model(self) -> str:
        """获取实际使用的模型任务名，空字符串时默认使用 replyer。"""
        return self.model.strip() or "replyer"


class FeedBotConfig(PluginConfigBase):
    """投喂插件配置。"""

    plugin: PluginSectionConfig = Field(default_factory=PluginSectionConfig)
    admin: AdminConfig = Field(default_factory=AdminConfig)
    sign: SignConfig = Field(default_factory=SignConfig)
    bot_attr: BotAttrConfig = Field(default_factory=BotAttrConfig)
    filter: FilterConfig = Field(default_factory=FilterConfig)
    llm: LLMConfig = Field(default_factory=LLMConfig)
