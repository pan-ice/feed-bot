from datetime import datetime
from importlib import util
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import asyncio
import sys
import time

import pytest

PLUGIN_DIR = Path(__file__).resolve().parents[1]
PACKAGE_NAME = "feed_bot_llm_test_plugin"


def _load_plugin_package() -> None:
    if PACKAGE_NAME in sys.modules:
        return
    spec = util.spec_from_file_location(
        PACKAGE_NAME,
        PLUGIN_DIR / "__init__.py",
        submodule_search_locations=[str(PLUGIN_DIR)],
    )
    assert spec is not None and spec.loader is not None
    module = util.module_from_spec(spec)
    sys.modules[PACKAGE_NAME] = module
    spec.loader.exec_module(module)


_load_plugin_package()

config_module = __import__(f"{PACKAGE_NAME}.config", fromlist=["*"])
group_rules_module = __import__(f"{PACKAGE_NAME}.group_rules", fromlist=["*"])
loops_module = __import__(f"{PACKAGE_NAME}.loops", fromlist=["*"])

FeedBotConfig = config_module.FeedBotConfig
GroupRuleOverrides = group_rules_module.GroupRuleOverrides
LoopTasksMixin = loops_module.LoopTasksMixin


class FakeLogger:
    def warning(self, message: str) -> None:
        del message

    def error(self, message: str) -> None:
        del message


class FakeNewLLM:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def generate(
        self,
        prompt: str,
        model: str = "",
        temperature: float | None = None,
        max_tokens: int | None = None,
        *,
        task_name: str = "utils",
        model_name: str = "",
        **kwargs: Any,
    ) -> dict[str, str]:
        self.calls.append(
            {
                "prompt": prompt,
                "model": model,
                "temperature": temperature,
                "max_tokens": max_tokens,
                "task_name": task_name,
                "model_name": model_name,
                **kwargs,
            }
        )
        return {"response": "收到啦！"}


class FakeOldLLM:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def generate(
        self,
        prompt: str,
        model: str = "",
        temperature: float = 0.7,
        max_tokens: int = 2000,
        **kwargs: Any,
    ) -> dict[str, str]:
        self.calls.append(
            {
                "prompt": prompt,
                "model": model,
                "temperature": temperature,
                "max_tokens": max_tokens,
                **kwargs,
            }
        )
        return {"response": "收到啦！"}


class FakePluginConfig:
    async def get(self, key: str, default: str) -> str:
        del key
        return default


class FakeChat:
    def __init__(self) -> None:
        self.streams = [{"group_id": "group", "session_id": "stream"}]

    async def get_group_streams(self) -> list[dict[str, str]]:
        return self.streams


class FakeSend:
    def __init__(self, on_send: Any) -> None:
        self.messages: list[tuple[str, str]] = []
        self._on_send = on_send

    async def text(self, content: str, stream_id: str) -> None:
        self.messages.append((content, stream_id))
        self._on_send()


class FakeContext:
    def __init__(self, on_send: Any, llm: Any) -> None:
        self.llm = llm
        self.config = FakePluginConfig()
        self.chat = FakeChat()
        self.send = FakeSend(on_send)
        self.logger = FakeLogger()


class FakeDatabase:
    is_open = True

    def __init__(self) -> None:
        self.rules: dict[str, GroupRuleOverrides] = {}
        self.last_reminder: dict[str, float] = {}
        self.reminders: list[str] = []

    async def get_group_rules(self, group_id: str) -> GroupRuleOverrides:
        return self.rules.get(group_id, GroupRuleOverrides())

    async def get_satiety(self, group_id: str) -> float:
        del group_id
        return 10.0

    async def fetchone(self, query: str, params: tuple[str]) -> tuple[float]:
        del query
        return (self.last_reminder.get(params[0], 0.0),)

    async def execute_commit(self, query: str, params: tuple[float, str]) -> None:
        del query
        self.reminders.append(params[1])


class LoopHarness(LoopTasksMixin):
    def __init__(self, llm: Any | None = None) -> None:
        self.config = FeedBotConfig()
        self._running = True
        self.db = FakeDatabase()
        self.ctx = FakeContext(self._stop_after_send, llm or FakeNewLLM())

    def _is_group_enabled(self, group_id: str) -> bool:
        del group_id
        return True

    def _stop_after_send(self) -> None:
        self._running = False


@pytest.mark.parametrize(
    ("llm_type", "route_key"),
    [(FakeNewLLM, "task_name"), (FakeOldLLM, "model")],
)
@pytest.mark.asyncio
async def test_feed_reply_supports_new_and_old_sdk(
    llm_type: type[Any], route_key: str
) -> None:
    llm = llm_type()
    harness = LoopHarness(llm)

    result = await harness._generate_feed_reply(
        user_nickname="测试用户",
        item_name="面包",
        item_emoji="🍞",
        quantity=1,
        feed_reply_hint="",
        satiety_before=10.0,
        satiety_after=20.0,
        satiety_bonus=10.0,
        recent_feeds=[],
    )

    assert result == "收到啦！"
    assert llm.calls[0][route_key] == "replyer"
    if route_key == "task_name":
        assert llm.calls[0]["model"] == ""
    else:
        assert "task_name" not in llm.calls[0]


@pytest.mark.parametrize(
    ("llm_type", "route_key"),
    [(FakeNewLLM, "task_name"), (FakeOldLLM, "model")],
)
@pytest.mark.asyncio
async def test_seek_feed_supports_new_and_old_sdk(
    llm_type: type[Any], route_key: str
) -> None:
    llm = llm_type()
    harness = LoopHarness(llm)
    harness.config.bot_attr.quiet_hours = ""

    await harness._seek_feed_loop()

    assert harness.ctx.send.messages == [("收到啦！", "stream")]
    assert llm.calls[0][route_key] == "replyer"
    if route_key == "task_name":
        assert llm.calls[0]["model"] == ""
    else:
        assert "task_name" not in llm.calls[0]


@pytest.mark.asyncio
async def test_seek_feed_respects_each_groups_hours_threshold_and_cooldown(monkeypatch: pytest.MonkeyPatch) -> None:
    harness = LoopHarness()
    harness.config.llm.enabled = False
    harness.config.bot_attr.quiet_hours = "23:00-08:00"
    harness.config.bot_attr.seek_feed_threshold = 5
    harness.config.bot_attr.seek_feed_messages = ["来投喂吧"]
    monkeypatch.setattr(group_rules_module, "datetime", SimpleNamespace(now=lambda: datetime(2026, 12, 4, 1)))

    harness.db.rules = {
        "quiet": GroupRuleOverrides(seek_feed_threshold=20),
        "threshold": GroupRuleOverrides(quiet_hours="", seek_feed_threshold=0),
        "cooldown": GroupRuleOverrides(quiet_hours="", seek_feed_threshold=20, seek_feed_cooldown=60),
        "eligible": GroupRuleOverrides(quiet_hours="", seek_feed_threshold=20, seek_feed_cooldown=0),
    }
    harness.db.last_reminder = {"cooldown": time.time(), "eligible": time.time()}
    harness.ctx.chat.streams = [{"group_id": name, "session_id": name} for name in harness.db.rules]

    await asyncio.wait_for(harness._seek_feed_loop(), timeout=1)

    assert harness.ctx.send.messages == [("来投喂吧", "eligible")]
    assert harness.db.reminders == ["eligible"]


@pytest.mark.asyncio
async def test_seek_feed_does_not_send_if_quiet_hours_begin_while_generating(monkeypatch: pytest.MonkeyPatch) -> None:
    harness = LoopHarness()
    harness.config.bot_attr.quiet_hours = "23:00-08:00"
    now = datetime(2026, 12, 4, 22, 59)
    monkeypatch.setattr(group_rules_module, "datetime", SimpleNamespace(now=lambda: now))

    async def generate(**kwargs: Any) -> dict[str, str]:
        nonlocal now
        now = now.replace(hour=23, minute=0)
        harness._running = False
        return {"response": "来投喂吧"}

    monkeypatch.setattr(harness, "_generate_llm", generate)
    await asyncio.wait_for(harness._seek_feed_loop(), timeout=1)

    assert harness.ctx.send.messages == []
    assert harness.db.reminders == []


@pytest.mark.parametrize("during_generation", [False, True], ids=["before-check", "while-generating"])
@pytest.mark.asyncio
async def test_seek_feed_skips_suspended_group(
    monkeypatch: pytest.MonkeyPatch, during_generation: bool
) -> None:
    harness = LoopHarness()
    harness.config.bot_attr.quiet_hours = ""
    harness.ctx.chat.streams.append({"group_id": "other", "session_id": "other-stream"})
    suspended = set() if during_generation else {"group"}
    generation_calls = 0

    async def generate(**kwargs: Any) -> dict[str, str]:
        nonlocal generation_calls
        generation_calls += 1
        suspended.add("group")
        return {"response": "来投喂吧"}

    monkeypatch.setattr(harness, "_is_group_enabled", lambda group_id: group_id not in suspended)
    monkeypatch.setattr(harness, "_generate_llm", generate)
    await asyncio.wait_for(harness._seek_feed_loop(), timeout=1)

    assert generation_calls == (2 if during_generation else 1)
    assert harness.ctx.send.messages == [("来投喂吧", "other-stream")]
    assert harness.db.reminders == ["other"]
