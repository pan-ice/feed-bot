"""投喂管理页的静态 API，由 MaiBot WebUI 宿主鉴权。"""

from typing import Any, Dict, List, Tuple

import asyncio
import math
import re
import sqlite3

from maibot_sdk import API, PluginContext
from tomlkit.exceptions import TOMLKitError

from .commands_admin import AdminCommandsMixin
from .commands_user import FEED_RULES_TEXT, MAX_BATCH_QUANTITY
from .config import MAX_SAFE_INTEGER
from .config_file import FeedConfigFile
from .group_rules import GroupRuleOverrides, quiet_hours_status
from .qq_roles import is_qq_id

PAGE_SIZE = 20
QQ_ADMIN_MANAGEMENT_MODES = {"inherit": None, "allow": True, "deny": False}


def _valid_id(value: str) -> bool:
    return 0 < len(value) <= 128 and re.search(r"[\s,:|]", value) is None


def _page(rows: List[Tuple[Any, ...]], *fields: str) -> Dict[str, Any]:
    return {"rows": [dict(zip(fields, row, strict=True)) for row in rows[:PAGE_SIZE]], "more": len(rows) > PAGE_SIZE}


class FeedWebUIMixin(AdminCommandsMixin):
    ctx: PluginContext
    config_file: FeedConfigFile

    @API("feed_webui_settings")
    async def webui_settings(self) -> Dict[str, Any]:
        try:
            config, revision = await asyncio.to_thread(self.config_file.snapshot)
        except (OSError, ValueError, TOMLKitError) as error:
            return {"error": f"无法读取投喂插件配置：{error}"}
        return {
            "values": config.model_dump(mode="json"),
            "revision": revision,
            "sign_override": await self.db.get_sign_points_override(),
        }

    @API("feed_webui_save_settings")
    async def webui_save_settings(
        self,
        revision: str,
        settings: Dict[str, Any],
        apply_sign_default: bool = False,
    ) -> Dict[str, str]:
        use_config_sign = apply_sign_default or "base_points" in settings.get("sign", {})
        try:
            await asyncio.to_thread(self.config_file.save, revision, settings)
        except (OSError, ValueError, TOMLKitError) as error:
            return {"error": f"未能保存投喂配置：{error}"}
        if use_config_sign:
            try:
                await self.db.clear_sign_points_override()
            except sqlite3.Error as error:
                self.ctx.logger.exception("投喂配置已保存，但未能清除签到积分覆盖值")
                return {"error": f"配置文件已保存，但清除签到积分覆盖值失败：{error}"}
        return {"message": "已保存到投喂插件的 config.toml，MaiBot 会自动应用变更。"}

    @API("feed_webui_info")
    async def webui_info(self) -> Dict[str, Any]:
        qq_admin_default = self.db.config.filter.qq_admin_management
        groups = {
            group_id: {
                "id": group_id,
                "name": "",
                "enabled": enabled,
                "suspended": suspended,
                "admins": admins,
                "qq_admin_management": enabled and is_qq_id(group_id) and (
                    qq_admin_default if qq_override is None else qq_override
                ),
                "qq_admin_management_override": qq_override,
            }
            for group_id, enabled, suspended, admins, qq_override in await self.db.list_groups()
        }
        streams = await self.ctx.chat.get_group_streams()
        if not isinstance(streams, list):
            raise RuntimeError("未能从 MaiBot 读取群聊列表")
        for stream in streams:
            group_id = str(stream["group_id"])
            if group_id:
                group = groups.setdefault(group_id, {
                    "id": group_id, "name": "", "enabled": False, "suspended": False,
                    "admins": [], "qq_admin_management": False, "qq_admin_management_override": None,
                })
                if stream["group_name"]:
                    group["name"] = stream["group_name"]

        sign = self.config.sign
        attr = self.config.bot_attr
        llm = self.config.llm
        return {
            "groups": sorted(
                groups.values(), key=lambda group: (not group["enabled"], not group["suspended"], group["name"], group["id"])
            ),
            "bot_admins": self.config.admin.admin_users,
            "qq_admin_management_default": qq_admin_default,
            "sign_base": await self.db.resolve_sign_base_points(sign.base_points),
            "sign_cap": sign.max_sign_points,
            "reminders": {
                "initial": attr.initial_satiety,
                "decay_per_hour": attr.satiety_decay_rate,
                "threshold": attr.seek_feed_threshold,
                "cooldown_seconds": attr.seek_feed_cooldown,
                "quiet_hours": attr.quiet_hours,
                "llm": llm.enabled,
                "model": llm.model,
            },
            "rules": FEED_RULES_TEXT,
            "max_quantity": MAX_BATCH_QUANTITY,
        }

    async def _webui_history(self, group_id: str, page: int, user_id: str = "") -> Dict[str, Any]:
        rows = await self.db.execute(
            """
            SELECT substr(nickname, 1, 200), user_id, item_name, item_emoji, quantity,
                   substr(reply_text, 1, 4000), created_at
            FROM feed_records WHERE group_id = ? AND (? = '' OR user_id = ?)
            ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?
            """,
            (group_id, user_id, user_id, PAGE_SIZE + 1, page * PAGE_SIZE),
        )
        prefix = f"{group_id}:" if group_id else ""
        history = _page(rows, "nickname", "user_id", "name", "emoji", "quantity", "reply", "time")
        for record in history["rows"]:
            record["user_id"] = record["user_id"].removeprefix(prefix)
        return history

    @API("feed_webui_group")
    async def webui_group(self, group_id: str, history_page: int = 0) -> Dict[str, Any]:
        if not _valid_id(group_id):
            return {"error": "请输入有效的群号"}
        prefix = f"{group_id}:"
        upper = f"{group_id};"
        points = await self.db.execute(
            """
            SELECT user_id, substr(nickname, 1, 200), points FROM users
            WHERE user_id >= ? AND user_id < ? ORDER BY points DESC, user_id LIMIT 10
            """,
            (prefix, upper),
        )
        feeds = await self.db.execute(
            """
            SELECT user_id, substr(nickname, 1, 200), total_feed_count FROM users
            WHERE user_id >= ? AND user_id < ? AND total_feed_count > 0
            ORDER BY total_feed_count DESC, user_id LIMIT 10
            """,
            (prefix, upper),
        )
        last_reminder = await self.db.fetchone(
            "SELECT last_seek_feed_time FROM feed_groups WHERE group_id = ?", (group_id,)
        )
        overrides = await self.db.get_group_rules(group_id)
        sign = await self.db.get_default_sign_config()
        defaults = {
            **sign.model_dump(),
            **self.db.config.bot_attr.model_dump(exclude={"seek_feed_messages"}),
        }
        configured = overrides.model_dump(exclude_none=True)
        effective = defaults | configured
        quiet_configured, quiet_now = quiet_hours_status(effective["quiet_hours"])
        return {
            "satiety": await self.db.get_satiety(group_id, initialize=False),
            "last_reminder": last_reminder[0] if last_reminder else 0,
            "group_rules": {
                "defaults": defaults,
                "overrides": configured,
                "effective": effective,
                "quiet_configured": quiet_configured,
                "quiet_now": quiet_now,
            },
            "points": [{"id": uid.removeprefix(prefix), "name": name, "value": value} for uid, name, value in points],
            "feeds": [{"id": uid.removeprefix(prefix), "name": name, "value": value} for uid, name, value in feeds],
            "history": await self._webui_history(group_id, history_page),
        }

    @API("feed_webui_save_group_rules")
    async def webui_save_group_rules(self, group_id: str, overrides: Dict[str, Any]) -> Dict[str, str]:
        if not _valid_id(group_id):
            return {"error": "请输入有效的群号"}
        try:
            rules = GroupRuleOverrides.model_validate(overrides)
        except ValueError as error:
            return {"error": f"群规则有误：{error}"}
        await self.db.save_group_rules(group_id, rules)
        return {"message": "已保存本群投喂规则。"}

    @API("feed_webui_shop")
    async def webui_shop(self, group_id: str = "", page: int = 0, show_archived: bool = False) -> Dict[str, Any]:
        if group_id and not _valid_id(group_id):
            return {"error": "请输入有效的群号"}
        rows = await self.db.execute(
            """
            SELECT item_id, name, emoji, substr(description, 1, 1000), price, satiety_bonus, is_on_sale,
                   substr(category, 1, 200), substr(feed_reply_hint, 1, 1000)
            FROM shop_items WHERE scope = ? AND group_id = ? AND (? OR is_on_sale = 1)
            ORDER BY is_on_sale DESC, price, item_id LIMIT ? OFFSET ?
            """,
            ("group" if group_id else "global", group_id, show_archived, PAGE_SIZE + 1, page * PAGE_SIZE),
        )
        return _page(rows, "id", "name", "emoji", "description", "price", "bonus", "on_sale", "category", "hint")

    @API("feed_webui_member")
    async def webui_member(
        self, user_id: str, group_id: str = "", bag_page: int = 0, history_page: int = 0
    ) -> Dict[str, Any]:
        if not _valid_id(user_id) or (group_id and not _valid_id(group_id)):
            return {"error": "请输入有效的群号和成员 QQ 号"}
        uid = self.db.user_key(user_id, group_id)
        profile = await self.db.fetchone(
            """
            SELECT nickname, points, total_sign_days, consecutive_sign_days, last_sign_time, total_feed_count
            FROM users WHERE user_id = ?
            """,
            (uid,),
        )
        if profile is None:
            return {"member": None}
        bag = await self.db.execute(
            """
            SELECT items.name, items.emoji, items.satiety_bonus, inventory.quantity, items.is_on_sale
            FROM user_inventory AS inventory JOIN shop_items AS items ON inventory.item_id = items.item_id
            WHERE inventory.user_id = ? AND inventory.quantity > 0
            ORDER BY items.name, items.item_id LIMIT ? OFFSET ?
            """,
            (uid, PAGE_SIZE + 1, bag_page * PAGE_SIZE),
        )
        return {
            "member": dict(zip(("name", "points", "signs", "streak", "last_sign", "feeds"), profile, strict=True)),
            "bag": _page(bag, "name", "emoji", "bonus", "quantity", "on_sale"),
            "history": await self._webui_history(group_id, history_page, uid),
        }

    @API("feed_webui_add_item")
    async def webui_add_item(
        self,
        name: str,
        price: int,
        bonus: float,
        group_id: str = "",
        emoji: str = "",
        description: str = "",
    ) -> Dict[str, str]:
        name = name.strip()
        if not name or any(character.isspace() for character in name):
            return {"error": "道具名不能为空或包含空白"}
        if group_id and not _valid_id(group_id):
            return {"error": "请输入有效的群号"}
        if not 0 <= price <= MAX_SAFE_INTEGER or not math.isfinite(bonus):
            return {"error": "价格或道具饱食度超出范围"}
        added = await self.db.add_shop_item(
            name,
            price,
            bonus,
            group_id=group_id,
            emoji=emoji.strip(),
            description=description.strip(),
            created_by="webui",
        )
        if not added:
            return {"error": f"当前商店已存在在售道具「{name}」"}
        return {"message": f"已上架「{name}」"}

    @API("feed_webui_archive_item")
    async def webui_archive_item(self, item_id: int, name: str, group_id: str = "") -> Dict[str, str]:
        if not await self.db.archive_shop_item(name, group_id, item_id=item_id):
            return {"error": "该道具已下架或不属于当前商店，请刷新"}
        return {"message": f"已下架「{name}」，现有背包库存不受影响"}

    @API("feed_webui_item_bonus")
    async def webui_item_bonus(self, item_id: int, name: str, bonus: float, group_id: str = "") -> Dict[str, str]:
        if not math.isfinite(bonus):
            return {"error": "饱食度增减必须是有限数字"}
        if not await self.db.set_item_satiety(name, bonus, group_id, item_id=item_id):
            return {"error": "未找到当前商店中的在售道具，请刷新"}
        return {"message": f"已将「{name}」的饱食度增减改为 {bonus:+g}"}

    @API("feed_webui_satiety")
    async def webui_satiety(self, group_id: str, value: float) -> Dict[str, str]:
        if not _valid_id(group_id) or not 0 <= value <= 100:
            return {"error": "请选择群聊并填入 0–100 的饱食度"}
        await self.db.set_satiety(value, group_id)
        return {"message": f"已将群 {group_id} 的饱食度设为 {value:g}"}

    @API("feed_webui_points")
    async def webui_points(self, user_id: str, group_id: str, amount: int) -> Dict[str, str]:
        if not _valid_id(group_id) or not _valid_id(user_id):
            return {"error": "请选择群聊并输入有效的成员 QQ 号"}
        if not -MAX_SAFE_INTEGER <= amount <= MAX_SAFE_INTEGER:
            return {"error": "调整的积分数量超出范围"}
        await self.db.adjust_user_points(user_id, group_id, amount)
        return {"message": f"已调整成员 {user_id} 的积分（{amount:+d}）"}

    @API("feed_webui_reset_sign")
    async def webui_reset_sign(self, user_id: str, group_id: str) -> Dict[str, str]:
        if not _valid_id(group_id) or not _valid_id(user_id):
            return {"error": "请选择群聊并输入有效的成员 QQ 号"}
        if not await self.db.reset_user_sign(user_id, group_id):
            return {"error": "当前群没有该成员的签到记录"}
        return {"message": f"已重置成员 {user_id} 的签到记录"}

    @API("feed_webui_group_authorization")
    async def webui_group_authorization(self, group_id: str, suspended: bool) -> Dict[str, str]:
        if not _valid_id(group_id):
            return {"error": "请选择有效的群"}
        if not await self.db.set_group_authorization_suspended(group_id, suspended):
            return {"error": "该群尚未授权，无法停用或恢复"}
        if suspended:
            self._enabled_groups.discard(group_id)
            return {"message": f"已停用群 {group_id} 的投喂，原有权限和数据已保留。"}
        self._enabled_groups.add(group_id)
        return {"message": f"已恢复群 {group_id} 的投喂。"}

    @API("feed_webui_grant")
    async def webui_grant(self, group_id: str, user_id: str) -> Dict[str, str]:
        if not _valid_id(group_id) or not _valid_id(user_id):
            return {"error": "请输入有效的群号和管理员 QQ 号"}
        if not await self._grant_group_admin(group_id, user_id):
            return {"error": "该群已停用，请先恢复群投喂再授权管理员"}
        return {"message": f"已启用群 {group_id} 的投喂，并授权管理员 {user_id}"}

    @API("feed_webui_revoke")
    async def webui_revoke(self, group_id: str, user_id: str) -> Dict[str, str]:
        if not _valid_id(group_id) or not _valid_id(user_id):
            return {"error": "请输入有效的群号和管理员 QQ 号"}
        if self._is_bot_admin(user_id):
            return {"error": "无法在群内取消 Bot 管理员的权限"}
        if not await self.db.remove_group_admin(group_id, user_id):
            return {"error": "该成员未被授权为此群的管理员"}
        return {"message": f"已移除群 {group_id} 的管理员 {user_id}，不影响群投喂开关"}

    @API("feed_webui_qq_admin_management")
    async def webui_qq_admin_management(self, group_id: str, mode: str) -> Dict[str, str]:
        if not is_qq_id(group_id):
            return {"error": "请选择有效的 QQ 群"}
        if mode not in QQ_ADMIN_MANAGEMENT_MODES:
            return {"error": "请选择跟随全局、允许或禁止"}
        if not await self.db.set_qq_admin_management(group_id, QQ_ADMIN_MANAGEMENT_MODES[mode]):
            return {"error": "请先启用该群的投喂功能"}
        return {"message": "已保存本群的 QQ 群主和管理员权限。"}
