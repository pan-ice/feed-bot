"""投喂插件 — 管理员命令 Mixin。"""

from __future__ import annotations

from typing import Any, Dict

import re

from maibot_sdk import PluginContext

from .command_gate import FeedCommand
from .config import FeedBotConfig
from .db import AsyncDatabase
from .qq_roles import is_qq_group_manager
from .utils import is_likely_emoji

SET_SIGN_POINTS_COMMAND_PATTERN = r"^/投喂管理\s+签到积分(?:\s+(?P<value>.*))?$"


class AdminCommandsMixin:
    """管理员命令：全局商店、群商店、积分调整、属性设置、授权管理。"""

    # 这些属性由 FeedBotPlugin 提供，类型标注仅供静态分析
    db: AsyncDatabase
    config: FeedBotConfig
    ctx: PluginContext
    _enabled_groups: set[str]

    # ---- 权限与过滤 ----

    def _is_bot_admin(self, user_id: str) -> bool:
        """判断是否为Bot管理员。"""
        return user_id in self.config.admin.admin_users

    async def _is_group_admin(self, group_id: str, user_id: str) -> bool:
        """判断是否为指定群的管理员（含Bot管理员）。从数据库读取运行时授权。"""
        if self._is_bot_admin(user_id):
            return True
        admins = await self.db.get_group_admins(group_id)
        return user_id in admins

    async def _require_feed_management(
        self, group_id: str, user_id: str, target_group: str, stream_id: str, command_args: Dict[str, Any]
    ) -> bool:
        """授权业务操作，QQ群角色不参与插件授权管理。"""
        if self._is_bot_admin(user_id):
            return True
        if not group_id or target_group != group_id:
            await self.ctx.send.text("管理全局或其他群的投喂需要 Bot 管理员权限", stream_id)
            return False
        if await self._is_group_admin(group_id, user_id):
            return True
        if (
            command_args.get("platform") == "qq"
            and await self.db.qq_admin_management_enabled(group_id)
            and await is_qq_group_manager(self.ctx, group_id, user_id, command_args.get("message"))
        ):
            return True
        await self.ctx.send.text("只有本群投喂管理员才能执行此命令", stream_id)
        return False

    def _enabled_group_ids(self) -> set[str]:
        """返回从数据库恢复的已启用群号。"""
        return set(self._enabled_groups)

    def _is_group_enabled(self, group_id: str) -> bool:
        """判断群是否已在数据库中启用。"""
        return group_id in self._enabled_groups

    def _check_group_enabled(self, group_id: str) -> bool:
        """群聊时检查群是否授权，私聊时放行。未授权群静默忽略。"""
        if group_id and not self._is_group_enabled(group_id):
            return False
        return True

    async def _grant_group_admin(self, group_id: str, user_id: str) -> bool:
        if not await self.db.add_group_admin(group_id, user_id):
            return False
        self._enabled_groups.add(group_id)
        return True

    # ---- 道具参数解析 ----

    @staticmethod
    def _parse_item_rest(rest: str) -> tuple[float, str, str]:
        """从上架命令的剩余文本中提取饱食度、emoji 和描述。"""
        satiety_bonus = 5.0
        emoji = ""
        desc = ""
        if rest:
            satiety_match = re.search(r"饱食度(-?\d+(?:\.\d+)?)", rest)
            if satiety_match:
                satiety_bonus = float(satiety_match.group(1))
                rest = rest[:satiety_match.start()] + rest[satiety_match.end():]
                rest = rest.strip()
            if rest:
                tokens = rest.split(None, 1)
                first = tokens[0]
                if is_likely_emoji(first):
                    emoji = first
                    desc = tokens[1].strip() if len(tokens) > 1 else ""
                else:
                    desc = rest
        return satiety_bonus, emoji, desc

    # ---- Bot管理员命令 ----

    @FeedCommand(
        "admin_global_add_item",
        description="上架全局道具（Bot管理员）",
        pattern=r"^/投喂管理\s+全局上架\s+(?P<name>\S+)\s+(?P<price>\d+)(?:\s+(?P<rest>.+))?$",
    )
    async def handle_admin_global_add_item(
        self,
        stream_id: str = "",
        user_id: str = "",
        group_id: str = "",
        **kwargs: Any,
    ) -> tuple[bool, str, bool]:
        """处理 /投喂管理 全局上架 命令。"""
        if group_id:
            await self.ctx.send.text("Bot管理员命令请私聊Bot使用", stream_id)
            return False, "非私聊", True
        if not self._is_bot_admin(user_id):
            await self.ctx.send.text("只有Bot管理员才能执行此命令", stream_id)
            return False, "非管理员", True

        matched_groups = kwargs.get("matched_groups")
        if not isinstance(matched_groups, dict):
            matched_groups = {}

        name = str(matched_groups.get("name") or "").strip()
        price_str = str(matched_groups.get("price") or "").strip()
        rest = str(matched_groups.get("rest") or "").strip()

        if not name or not price_str:
            await self.ctx.send.text("用法：/投喂管理 全局上架 <名称> <价格> [emoji] [描述] [饱食度N]", stream_id)
            return False, "参数缺失", True

        try:
            price = int(price_str)
        except ValueError:
            await self.ctx.send.text("价格必须是整数", stream_id)
            return False, "价格格式错误", True

        satiety_bonus, emoji, desc = self._parse_item_rest(rest)

        if not await self.db.add_shop_item(
            name, price, satiety_bonus, emoji=emoji, description=desc, created_by=user_id,
        ):
            await self.ctx.send.text(f"全局道具「{name}」已存在", stream_id)
            return False, "道具已存在", True

        display = f"{emoji}{name}" if emoji else name
        await self.ctx.send.text(
            f"✅ 全局道具「{display}」已上架，价格：{price}积分，饱食度{satiety_bonus:+}", stream_id
        )
        return True, f"上架全局道具{name}", True

    @FeedCommand(
        "admin_global_remove_item",
        description="下架全局道具（Bot管理员）",
        pattern=r"^/投喂管理\s+全局下架\s+(?P<item_name>.+)$",
    )
    async def handle_admin_global_remove_item(
        self,
        stream_id: str = "",
        user_id: str = "",
        group_id: str = "",
        **kwargs: Any,
    ) -> tuple[bool, str, bool]:
        """处理 /投喂管理 全局下架 命令。"""
        if group_id:
            await self.ctx.send.text("Bot管理员命令请私聊Bot使用", stream_id)
            return False, "非私聊", True
        if not self._is_bot_admin(user_id):
            await self.ctx.send.text("只有Bot管理员才能执行此命令", stream_id)
            return False, "非管理员", True

        matched_groups = kwargs.get("matched_groups")
        if not isinstance(matched_groups, dict):
            matched_groups = {}
        item_name = str(matched_groups.get("item_name") or "").strip()
        if not item_name:
            await self.ctx.send.text("用法：/投喂管理 全局下架 <道具名>", stream_id)
            return False, "缺少道具名", True

        if not await self.db.archive_shop_item(item_name):
            await self.ctx.send.text(f"未找到全局道具「{item_name}」", stream_id)
            return False, "道具不存在", True

        await self.ctx.send.text(f"✅ 全局道具「{item_name}」已下架", stream_id)
        return True, f"下架全局道具{item_name}", True

    @FeedCommand(
        "admin_modify_satiety",
        description="修改道具饱食度（管理员）",
        pattern=r"^/投喂管理\s+修改饱食度\s+(?P<scope>全局|群)\s+(?P<item_name>.+?)\s+(?P<satiety>-?\d+(?:\.\d+)?)$",
    )
    async def handle_admin_modify_satiety(
        self,
        stream_id: str = "",
        user_id: str = "",
        group_id: str = "",
        **kwargs: Any,
    ) -> tuple[bool, str, bool]:
        """处理 /投喂管理 修改饱食度 命令。"""
        matched_groups = kwargs.get("matched_groups")
        if not isinstance(matched_groups, dict):
            matched_groups = {}

        scope = str(matched_groups.get("scope") or "").strip()
        item_name = str(matched_groups.get("item_name") or "").strip()
        satiety_str = str(matched_groups.get("satiety") or "").strip()

        if scope not in ("全局", "群") or not item_name or not satiety_str:
            await self.ctx.send.text("用法：/投喂管理 修改饱食度 <全局|群> <道具名> <饱食度>", stream_id)
            return False, "参数缺失", True

        effective_group = group_id if scope == "群" else ""
        if not await self._require_feed_management(group_id, user_id, effective_group, stream_id, kwargs):
            return False, "非管理员", True

        try:
            satiety_bonus = float(satiety_str)
        except ValueError:
            await self.ctx.send.text("饱食度必须是数字", stream_id)
            return False, "饱食度格式错误", True

        # 群道具：需要群号
        if scope == "群" and not group_id:
            await self.ctx.send.text("修改群道具饱食度需要在群聊中使用", stream_id)
            return False, "缺少群号", True
        scope_label = "全局" if scope == "全局" else "群内"
        if not await self.db.set_item_satiety(item_name, satiety_bonus, effective_group):
            await self.ctx.send.text(f"未找到{scope_label}在售道具「{item_name}」", stream_id)
            return False, "道具不存在", True

        await self.ctx.send.text(f"✅ {scope_label}道具「{item_name}」饱食度已修改为{satiety_bonus:+}", stream_id)
        return True, f"修改道具饱食度{item_name}", True

    @FeedCommand(
        "admin_points",
        description="调整用户积分（管理员）",
        pattern=r"^/投喂管理\s+积分\s+(?P<target_user>\S+)\s+(?P<amount>-?\d+)(?:\s+(?P<target_group>\S+))?$",
    )
    async def handle_admin_points(
        self,
        stream_id: str = "",
        user_id: str = "",
        group_id: str = "",
        **kwargs: Any,
    ) -> tuple[bool, str, bool]:
        """处理 /投喂管理 积分 命令。"""
        matched_groups = kwargs.get("matched_groups")
        if not isinstance(matched_groups, dict):
            matched_groups = {}

        target_user = str(matched_groups.get("target_user") or "").strip()
        amount_str = str(matched_groups.get("amount") or "").strip()
        target_group = str(matched_groups.get("target_group") or "").strip()
        effective_group = target_group or group_id
        if not await self._require_feed_management(group_id, user_id, effective_group, stream_id, kwargs):
            return False, "非管理员", True

        if not target_user or not amount_str:
            await self.ctx.send.text("用法：/投喂管理 积分 <QQ号> <数量> [群号]", stream_id)
            return False, "参数缺失", True

        if not effective_group:
            await self.ctx.send.text("需要指定群号：/投喂管理 积分 <QQ号> <数量> <群号>", stream_id)
            return False, "缺少群号", True

        try:
            amount = int(amount_str)
        except ValueError:
            await self.ctx.send.text("数量必须是整数", stream_id)
            return False, "数量格式错误", True

        await self.db.adjust_user_points(target_user, effective_group, amount)

        action = "增加" if amount >= 0 else "减少"
        await self.ctx.send.text(
            f"✅ 已为 {target_user} {action} {abs(amount)} 积分", stream_id
        )
        return True, f"调整积分{amount}", True

    @FeedCommand(
        "admin_attr",
        description="设置Bot属性（管理员）",
        pattern=r"^/投喂管理\s+属性\s+(?P<attr_key>\S+)\s+(?P<attr_value>\d+\.?\d*)(?:\s+(?P<target_group>\S+))?$",
    )
    async def handle_admin_attr(
        self,
        stream_id: str = "",
        user_id: str = "",
        group_id: str = "",
        **kwargs: Any,
    ) -> tuple[bool, str, bool]:
        """处理 /投喂管理 属性 命令。"""
        matched_groups = kwargs.get("matched_groups")
        if not isinstance(matched_groups, dict):
            matched_groups = {}

        attr_key = str(matched_groups.get("attr_key") or "").strip()
        attr_value_str = str(matched_groups.get("attr_value") or "").strip()
        target_group = str(matched_groups.get("target_group") or "").strip()
        effective_group = target_group or group_id
        if not await self._require_feed_management(group_id, user_id, effective_group, stream_id, kwargs):
            return False, "非管理员", True

        if not attr_key or not attr_value_str:
            await self.ctx.send.text(
                "用法：/投喂管理 属性 <属性名> <值> [群号]（属性名支持 satiety / 饱食度）",
                stream_id,
            )
            return False, "参数缺失", True

        if attr_key not in ("satiety", "饱食度"):
            await self.ctx.send.text(
                "无效属性名，当前仅支持：satiety / 饱食度", stream_id
            )
            return False, "无效属性名", True

        if not effective_group:
            await self.ctx.send.text("需要指定群号：/投喂管理 属性 satiety <值> <群号>", stream_id)
            return False, "缺少群号", True

        try:
            attr_value = float(attr_value_str)
        except ValueError:
            await self.ctx.send.text("属性值必须是数字", stream_id)
            return False, "属性值格式错误", True

        await self.db.set_satiety(attr_value, effective_group)

        await self.ctx.send.text(
            f"✅ 群 {effective_group} 饱食度已设置为 {attr_value:.0f}", stream_id
        )
        return True, f"设置属性{attr_key}", True

    @FeedCommand(
        "admin_reset_sign",
        description="重置用户签到（管理员）",
        pattern=r"^/投喂管理\s+重置签到\s+(?P<target_user>\S+)(?:\s+(?P<target_group>\S+))?$",
    )
    async def handle_admin_reset_sign(
        self,
        stream_id: str = "",
        user_id: str = "",
        group_id: str = "",
        **kwargs: Any,
    ) -> tuple[bool, str, bool]:
        """处理 /投喂管理 重置签到 命令。"""
        matched_groups = kwargs.get("matched_groups")
        if not isinstance(matched_groups, dict):
            matched_groups = {}

        target_user = str(matched_groups.get("target_user") or "").strip()
        target_group = str(matched_groups.get("target_group") or "").strip()
        effective_group = target_group or group_id
        if not await self._require_feed_management(group_id, user_id, effective_group, stream_id, kwargs):
            return False, "非管理员", True

        if not target_user:
            await self.ctx.send.text("用法：/投喂管理 重置签到 <QQ号> [群号]", stream_id)
            return False, "参数缺失", True

        if not effective_group:
            await self.ctx.send.text("需要指定群号：/投喂管理 重置签到 <QQ号> <群号>", stream_id)
            return False, "缺少群号", True

        await self.db.reset_user_sign(target_user, effective_group)

        await self.ctx.send.text(f"✅ 已重置 {target_user} 的签到记录", stream_id)
        return True, f"重置签到{target_user}", True

    @FeedCommand(
        "admin_set_sign_points",
        description="设置全局签到基础积分（Bot管理员）",
        pattern=SET_SIGN_POINTS_COMMAND_PATTERN,
    )
    async def handle_admin_set_sign_points(
        self,
        stream_id: str = "",
        user_id: str = "",
        group_id: str = "",
        **kwargs: Any,
    ) -> tuple[bool, str, bool]:
        """处理 /投喂管理 签到积分 命令，设置全局签到基础积分。"""
        if group_id:
            await self.ctx.send.text("Bot管理员命令请私聊Bot使用", stream_id)
            return False, "非私聊", True
        if not self._is_bot_admin(user_id):
            await self.ctx.send.text("只有Bot管理员才能执行此命令", stream_id)
            return False, "非管理员", True

        matched_groups = kwargs.get("matched_groups")
        if not isinstance(matched_groups, dict):
            matched_groups = {}

        value_str = str(matched_groups.get("value") or "").strip()
        if not value_str:
            await self.ctx.send.text("用法：/投喂管理 签到积分 <数值>", stream_id)
            return False, "参数缺失", True

        try:
            value = int(value_str)
        except ValueError:
            await self.ctx.send.text("数值必须是整数", stream_id)
            return False, "数值格式错误", True

        # 命令设置是独立于 config.toml 的全局持久化覆盖值
        try:
            await self.db.set_sign_base_points(value)
        except ValueError as error:
            await self.ctx.send.text(str(error), stream_id)
            return False, "数值超出范围", True

        await self.ctx.send.text(f"✅ 签到基础积分已设置为 {value}", stream_id)
        return True, f"设置签到积分{value}", True

    @FeedCommand(
        "admin_grant",
        description="授权群管理员（管理员）",
        pattern=r"^/投喂管理\s+授权\s+(?P<group_id>\S+)\s+(?P<target_user>\S+)$",
    )
    async def handle_admin_grant(
        self,
        stream_id: str = "",
        user_id: str = "",
        group_id: str = "",
        **kwargs: Any,
    ) -> tuple[bool, str, bool]:
        """处理 /投喂管理 授权 命令。"""
        if group_id:
            if not await self._is_group_admin(group_id, user_id):
                await self.ctx.send.text("只有管理员才能执行此命令", stream_id)
                return False, "非管理员", True
        elif not self._is_bot_admin(user_id):
            await self.ctx.send.text("只有Bot管理员才能执行此命令", stream_id)
            return False, "非管理员", True

        matched_groups = kwargs.get("matched_groups")
        if not isinstance(matched_groups, dict):
            matched_groups = {}

        target_group_id = str(matched_groups.get("group_id") or "").strip()
        target_user = str(matched_groups.get("target_user") or "").strip()

        if not target_group_id or not target_user:
            await self.ctx.send.text("用法：/投喂管理 授权 <群号> <QQ号>", stream_id)
            return False, "参数缺失", True

        if group_id and target_group_id != group_id:
            await self.ctx.send.text("群聊中只能授权当前群的管理员", stream_id)
            return False, "跨群授权", True

        # 写入数据库（运行时授权）
        if not await self._grant_group_admin(target_group_id, target_user):
            await self.ctx.send.text("该群已停用，请先在 WebUI 恢复群投喂", stream_id)
            return False, "群投喂已停用", True

        await self.ctx.send.text(
            f"✅ 已授权 {target_user} 为群 {target_group_id} 的管理员", stream_id
        )
        return True, f"授权群管理员{target_user}", True

    @FeedCommand(
        "admin_revoke",
        description="取消群管理员授权（管理员）",
        pattern=r"^/投喂管理\s+取消授权\s+(?P<group_id>\S+)\s+(?P<target_user>\S+)$",
    )
    async def handle_admin_revoke(
        self,
        stream_id: str = "",
        user_id: str = "",
        group_id: str = "",
        **kwargs: Any,
    ) -> tuple[bool, str, bool]:
        """处理 /投喂管理 取消授权 命令。"""
        if group_id:
            if not await self._is_group_admin(group_id, user_id):
                await self.ctx.send.text("只有管理员才能执行此命令", stream_id)
                return False, "非管理员", True
        elif not self._is_bot_admin(user_id):
            await self.ctx.send.text("只有Bot管理员才能执行此命令", stream_id)
            return False, "非管理员", True

        matched_groups = kwargs.get("matched_groups")
        if not isinstance(matched_groups, dict):
            matched_groups = {}

        target_group_id = str(matched_groups.get("group_id") or "").strip()
        target_user = str(matched_groups.get("target_user") or "").strip()

        if not target_group_id or not target_user:
            await self.ctx.send.text("用法：/投喂管理 取消授权 <群号> <QQ号>", stream_id)
            return False, "参数缺失", True

        if group_id and target_group_id != group_id:
            await self.ctx.send.text("群聊中只能取消授权当前群的管理员", stream_id)
            return False, "跨群取消授权", True

        # 不允许取消 Bot 管理员的授权
        if self._is_bot_admin(target_user):
            await self.ctx.send.text("无法取消Bot管理员的授权", stream_id)
            return False, "无法取消Bot管理员", True

        # 从数据库移除（运行时授权）
        await self.db.remove_group_admin(target_group_id, target_user)

        await self.ctx.send.text(
            f"✅ 已取消 {target_user} 在群 {target_group_id} 的管理员权限", stream_id
        )
        return True, f"取消授权{target_user}", True

    @FeedCommand(
        "admin_list_groups",
        description="查看已授权的群及管理员（管理员）",
        pattern=r"^/投喂管理\s+群列表$",
    )
    async def handle_admin_list_groups(
        self,
        stream_id: str = "",
        user_id: str = "",
        group_id: str = "",
        **kwargs: Any,
    ) -> tuple[bool, str, bool]:
        """处理 /投喂管理 群列表 命令，显示所有已配置群及其管理员。"""
        del kwargs

        if group_id:
            if not await self._is_group_admin(group_id, user_id):
                await self.ctx.send.text("只有管理员才能执行此命令", stream_id)
                return False, "非管理员", True
        elif not self._is_bot_admin(user_id):
            await self.ctx.send.text("只有Bot管理员才能执行此命令", stream_id)
            return False, "非管理员", True

        # 从数据库获取已启用的群列表
        enabled_groups = self._enabled_group_ids()
        if not enabled_groups:
            await self.ctx.send.text("暂无已授权的群", stream_id)
            return True, "无授权群", True

        lines = ["📋 已授权群列表"]
        for gid in sorted(enabled_groups):
            admins = await self.db.get_group_admins(gid)
            if admins:
                admin_str = ", ".join(admins)
            else:
                admin_str = "（无管理员）"
            lines.append(f"  群 {gid}：{admin_str}")

        await self.ctx.send.text("\n".join(lines), stream_id)
        return True, "群列表", True

    # ---- 群管理员命令 ----

    @FeedCommand(
        "admin_group_add_item",
        description="上架群内道具（群管理员）",
        pattern=r"^/投喂管理\s+群上架\s+(?P<name>\S+)\s+(?P<price>\d+)(?:\s+(?P<rest>.+))?$",
    )
    async def handle_admin_group_add_item(
        self,
        stream_id: str = "",
        user_id: str = "",
        group_id: str = "",
        **kwargs: Any,
    ) -> tuple[bool, str, bool]:
        """处理 /投喂管理 群上架 命令。"""
        if not group_id:
            await self.ctx.send.text("群上架仅支持在群聊中使用", stream_id)
            return False, "非群聊", True

        if not await self._require_feed_management(group_id, user_id, group_id, stream_id, kwargs):
            return False, "非管理员", True

        matched_groups = kwargs.get("matched_groups")
        if not isinstance(matched_groups, dict):
            matched_groups = {}

        name = str(matched_groups.get("name") or "").strip()
        price_str = str(matched_groups.get("price") or "").strip()
        rest = str(matched_groups.get("rest") or "").strip()

        if not name or not price_str:
            await self.ctx.send.text("用法：/投喂管理 群上架 <名称> <价格> [emoji] [描述] [饱食度N]", stream_id)
            return False, "参数缺失", True

        try:
            price = int(price_str)
        except ValueError:
            await self.ctx.send.text("价格必须是整数", stream_id)
            return False, "价格格式错误", True

        satiety_bonus, emoji, desc = self._parse_item_rest(rest)

        if not await self.db.add_shop_item(
            name, price, satiety_bonus, group_id=group_id, emoji=emoji, description=desc, created_by=user_id,
        ):
            await self.ctx.send.text(f"本群道具「{name}」已存在", stream_id)
            return False, "道具已存在", True

        display = f"{emoji}{name}" if emoji else name
        await self.ctx.send.text(
            f"✅ 本群道具「{display}」已上架，价格：{price}积分，饱食度{satiety_bonus:+}", stream_id
        )
        return True, f"群上架{name}", True

    @FeedCommand(
        "admin_group_remove_item",
        description="下架群内道具（群管理员）",
        pattern=r"^/投喂管理\s+群下架\s+(?P<item_name>.+)$",
    )
    async def handle_admin_group_remove_item(
        self,
        stream_id: str = "",
        user_id: str = "",
        group_id: str = "",
        **kwargs: Any,
    ) -> tuple[bool, str, bool]:
        """处理 /投喂管理 群下架 命令。"""
        if not group_id:
            await self.ctx.send.text("群下架仅支持在群聊中使用", stream_id)
            return False, "非群聊", True

        if not await self._require_feed_management(group_id, user_id, group_id, stream_id, kwargs):
            return False, "非管理员", True

        matched_groups = kwargs.get("matched_groups")
        if not isinstance(matched_groups, dict):
            matched_groups = {}
        item_name = str(matched_groups.get("item_name") or "").strip()
        if not item_name:
            await self.ctx.send.text("用法：/投喂管理 群下架 <道具名>", stream_id)
            return False, "缺少道具名", True

        if not await self.db.archive_shop_item(item_name, group_id):
            await self.ctx.send.text(f"未找到本群道具「{item_name}」", stream_id)
            return False, "道具不存在", True

        await self.ctx.send.text(f"✅ 本群道具「{item_name}」已下架", stream_id)
        return True, f"群下架{item_name}", True
