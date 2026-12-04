"""投喂指令共用的群授权状态与静默拦截。"""

from functools import wraps
from inspect import signature
from typing import Any, Awaitable, Callable, Protocol, Tuple

from maibot_sdk import Command

from .db import AsyncDatabase

CommandResult = Tuple[bool, str | None, bool]
CommandHandler = Callable[..., Awaitable[CommandResult]]


class _CommandOwner(Protocol):
    db: AsyncDatabase


def FeedCommand(name: str, *, description: str, pattern: str) -> Callable[[CommandHandler], CommandHandler]:
    """在权限判断、回复和业务操作前拦截已停用或处于静默的群指令。"""
    def decorate(handler: CommandHandler) -> CommandHandler:
        handler_signature = signature(handler)

        @wraps(handler)
        async def guarded(self: _CommandOwner, *args: Any, **kwargs: Any) -> CommandResult:
            group_id = handler_signature.bind(self, *args, **kwargs).arguments.get("group_id", "")
            if group_id and await self.db.should_ignore_group_commands(group_id):
                return True, None, True
            return await handler(self, *args, **kwargs)

        return Command(name, description=description, pattern=pattern)(guarded)

    return decorate
