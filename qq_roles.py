"""通过当前 QQ 适配器核验入站消息的群管理身份。"""

from typing import Any, Mapping

import asyncio
import re

from maibot_sdk import PluginContext

_QQ_ID = re.compile(r"[1-9][0-9]{0,18}")
_LEGACY_NAPCAT = "maibot-team.napcat-adapter"
_UNIFIED_QQ = "maibot-team.snowluma-adapter"
_UNIFIED_PROFILES = ("napcat", "snowluma", "onebot_v11")


def is_qq_id(identifier: str) -> bool:
    return _QQ_ID.fullmatch(identifier) is not None


async def is_qq_group_manager(ctx: PluginContext, group_id: str, user_id: str, message: Any) -> bool:
    """只接受 QQ 群原始消息；群号、发送者和角色均须与适配器查询一致。"""
    if not is_qq_id(group_id) or not is_qq_id(user_id):
        return False
    if not isinstance(message, Mapping) or message.get("platform") != "qq":
        return False
    info = message.get("message_info")
    if not isinstance(info, Mapping):
        return False
    group = info.get("group_info")
    user = info.get("user_info")
    metadata = info.get("additional_config")
    if not isinstance(group, Mapping) or group.get("group_id") != group_id:
        return False
    if not isinstance(user, Mapping) or user.get("user_id") != user_id:
        return False
    if not isinstance(metadata, Mapping) or metadata.get("relayed_by_plugin"):
        return False
    if metadata.get("napcat_message_type") != "group":
        return False

    client_type = metadata.get("client_type")
    if client_type is None:
        adapter = _LEGACY_NAPCAT
    elif client_type in _UNIFIED_PROFILES:
        adapter = _UNIFIED_QQ
    else:
        return False

    try:
        member = await asyncio.wait_for(
            ctx.api.call(
                f"{adapter}.adapter.napcat.group.get_group_member_info",
                version="1",
                group_id=group_id,
                user_id=user_id,
                no_cache=True,
            ),
            timeout=5,
        )
    except Exception:
        ctx.logger.warning("投喂插件调用 %s 查询 QQ 群成员失败", adapter, exc_info=True)
        return False

    if (
        not isinstance(member, Mapping)
        or member.get("success") is False
        or str(member.get("group_id")) != group_id
        or str(member.get("user_id")) != user_id
        or member.get("role") not in ("owner", "admin", "member")
    ):
        ctx.logger.warning("投喂插件无法从 %s 核验 QQ 群成员身份，请检查适配器及 API 调用权限", adapter)
        return False
    return member["role"] in ("owner", "admin")
