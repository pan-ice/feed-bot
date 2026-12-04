"""投喂插件 — 签到积分+商店道具+投喂Bot+定时求投喂

支持全局/群内两层商店、管理员指令和黑白名单。
"""

from __future__ import annotations

from typing import Any

import asyncio

from maibot_sdk import MaiBotPlugin
from tomlkit.exceptions import TOMLKitError

from .commands_user import UserCommandsMixin
from .config import FeedBotConfig
from .config_file import FeedConfigFile
from .db import AsyncDatabase
from .loops import LoopTasksMixin
from .utils import DATA_DIR
from .webui_api import FeedWebUIMixin


class FeedBotPlugin(
    MaiBotPlugin, UserCommandsMixin, FeedWebUIMixin, LoopTasksMixin
):
    """投喂插件：签到积分+商店道具+投喂Bot+定时求投喂。"""

    config_model = FeedBotConfig

    def __init__(self) -> None:
        super().__init__()
        self.db = AsyncDatabase()
        self.config_file = FeedConfigFile()
        self._running: bool = False
        self._decay_task: asyncio.Task | None = None  # type: ignore[type-arg]
        self._seek_feed_task: asyncio.Task | None = None  # type: ignore[type-arg]
        self._enabled_groups: set[str] = set()

    # ---- 生命周期 ----

    async def on_load(self) -> None:
        """插件加载时初始化数据目录和数据库。"""
        import os
        os.makedirs(DATA_DIR, exist_ok=True)

        await self._localize_config_file()

        # 配置在 on_load 时才可用，此时传给 db
        self.db.config = self.config
        await asyncio.to_thread(self.db.open)

        # 配置只初始化新群，运行时群授权从数据库恢复
        await self.db.initialize_group_admins_from_config(self.config)
        self._enabled_groups = await self.db.get_enabled_group_ids()

        self._running = True
        self._decay_task = asyncio.create_task(self._attr_decay_loop())
        self._seek_feed_task = asyncio.create_task(self._seek_feed_loop())

        self.ctx.logger.info("投喂插件已加载")

    async def _localize_config_file(self) -> None:
        try:
            await asyncio.to_thread(self.config_file.localize)
        except (OSError, ValueError, TOMLKitError) as error:
            self.ctx.logger.warning("无法写入投喂配置的中文说明：%s", error)

    async def _cancel_tasks(self) -> None:
        """取消并等待后台任务结束。"""
        tasks = []
        if self._decay_task:
            self._decay_task.cancel()
            tasks.append(self._decay_task)
            self._decay_task = None
        if self._seek_feed_task:
            self._seek_feed_task.cancel()
            tasks.append(self._seek_feed_task)
            self._seek_feed_task = None
        # 等待任务实际结束，避免关闭数据库时仍在操作
        for t in tasks:
            try:
                await t
            except asyncio.CancelledError:
                pass

    async def on_unload(self) -> None:
        """插件卸载时关闭数据库连接和后台任务。"""
        self._running = False
        await self._cancel_tasks()
        await asyncio.to_thread(self.db.close)
        self.ctx.logger.info("投喂插件已卸载")

    async def on_config_update(
        self, scope: str, config_data: dict[str, Any], version: str
    ) -> None:
        """配置热重载时重启后台任务并初始化新增授权群。"""
        if scope != "self":
            return

        await self.db.reload_config(self.config)
        # 配置只初始化新增群，不能覆盖数据库中的运行时授权
        await self.db.initialize_group_admins_from_config(self.config)
        self._enabled_groups = await self.db.get_enabled_group_ids()

        self.ctx.logger.info(f"投喂插件配置已更新 (v{version})，重启后台任务")

        await self._cancel_tasks()

        if self._running and self.db.is_open:
            self._decay_task = asyncio.create_task(self._attr_decay_loop())
            self._seek_feed_task = asyncio.create_task(self._seek_feed_loop())
        await self._localize_config_file()


# ---------------------------------------------------------------------------
# 工厂函数
# ---------------------------------------------------------------------------


def create_plugin() -> FeedBotPlugin:
    """创建投喂插件实例。"""
    return FeedBotPlugin()
