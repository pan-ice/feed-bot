from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta
from importlib import util
from inspect import Parameter, signature
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import asyncio
import json
import logging
import os
import re
import sqlite3
import sys
import threading
import time
import tomllib

import pytest
import pytest_asyncio
from maibot_sdk.components import collect_components
from maibot_sdk.context import PluginContext
from maibot_sdk.types import ComponentType

PLUGIN_DIR = Path(__file__).resolve().parents[1]
PACKAGE_NAME = "feed_bot_test_plugin"
PLUGIN_ID = "github.pan-ice.plugins-feed-bot"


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

commands_admin = __import__(f"{PACKAGE_NAME}.commands_admin", fromlist=["*"])
commands_user = __import__(f"{PACKAGE_NAME}.commands_user", fromlist=["*"])
config_module = __import__(f"{PACKAGE_NAME}.config", fromlist=["*"])
db_module = __import__(f"{PACKAGE_NAME}.db", fromlist=["*"])
group_rules_module = __import__(f"{PACKAGE_NAME}.group_rules", fromlist=["*"])
plugin_module = __import__(f"{PACKAGE_NAME}.plugin", fromlist=["*"])
webui_module = __import__(f"{PACKAGE_NAME}.webui_api", fromlist=["*"])

AdminCommandsMixin = commands_admin.AdminCommandsMixin
AsyncDatabase = db_module.AsyncDatabase
FeedBotConfig = config_module.FeedBotConfig
FeedWebUIMixin = webui_module.FeedWebUIMixin
GroupAdminEntry = config_module.GroupAdminEntry
MAX_SIGN_BASE_POINTS = config_module.MAX_SIGN_BASE_POINTS
SET_SIGN_POINTS_COMMAND_PATTERN = commands_admin.SET_SIGN_POINTS_COMMAND_PATTERN
UserCommandsMixin = commands_user.UserCommandsMixin
parse_item_request = commands_user.parse_item_request


class FakeSend:
    def __init__(self) -> None:
        self.messages: list[tuple[str, str]] = []

    async def text(self, content: str, stream_id: str) -> None:
        self.messages.append((content, stream_id))


class FakeChat:
    async def get_group_streams(self) -> list[dict[str, str]]:
        return [{"group_id": "group", "group_name": "投喂测试群"}, {"group_id": "other", "group_name": "其它群"}]


class FakeAPI:
    def __init__(self) -> None:
        self.member: Any = None
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def call(self, api_name: str, **kwargs: Any) -> Any:
        self.calls.append((api_name, kwargs))
        if isinstance(self.member, Exception):
            raise self.member
        return self.member


class FakeContext:
    def __init__(self) -> None:
        self.send = FakeSend()
        self.chat = FakeChat()
        self.api = FakeAPI()
        self.logger = logging.getLogger("feed_bot_test")


def _startup_instance(config_path: Path, context: FakeContext | PluginContext) -> plugin_module.FeedBotPlugin:
    config_path.touch(exist_ok=True)
    runtime = plugin_module.FeedBotPlugin()
    runtime.config_file = plugin_module.FeedConfigFile(config_path)
    runtime.set_plugin_config({})
    runtime._set_context(context)
    return runtime


def _write_probe_group(db_path: Path, group_id: str) -> None:
    database = AsyncDatabase(db_path, FeedBotConfig())
    database.open()
    database.close()
    with closing(sqlite3.connect(db_path)) as connection, connection:
        connection.execute("INSERT INTO feed_groups (group_id, created_at) VALUES (?, 0)", (group_id,))


class PluginHarness(UserCommandsMixin, FeedWebUIMixin):
    def __init__(self, db: AsyncDatabase, config_path: Path) -> None:
        self.db = db
        self.config = db.config
        self.config.admin.admin_users = ["bot-admin"]
        self.config_file = plugin_module.FeedConfigFile(config_path)
        self.ctx = FakeContext()
        self._enabled_groups: set[str] = set()

    def _check_group_enabled(self, group_id: str) -> bool:
        return True

    async def _generate_feed_reply(self, **kwargs: Any) -> str:
        return "好吃！"


@pytest_asyncio.fixture
async def plugin(tmp_path: Path):
    database = AsyncDatabase(tmp_path / "feed_bot.db", FeedBotConfig())
    await asyncio.to_thread(database.open)
    instance = PluginHarness(database, tmp_path / "config.toml")
    try:
        yield instance
    finally:
        await asyncio.to_thread(database.close)


@pytest.mark.asyncio
async def test_plugin_startup_migrates_uncheckpointed_data_and_uses_managed_database(
    plugin: PluginHarness, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    legacy_path = tmp_path / "feed_bot.db"
    managed_dir = tmp_path / "bot-space" / "data" / "plugins" / "github.pan-ice.plugins-feed-bot"
    monkeypatch.setattr(plugin_module, "LEGACY_DB_PATH", legacy_path)
    before_write = legacy_path.read_bytes()
    assert "message" in await plugin.webui_grant("10001", "20002")
    assert "message" in await plugin.webui_points("30003", "10001", 37)
    assert legacy_path.read_bytes() == before_write

    context = FakeContext()
    context.paths = SimpleNamespace(data_dir=managed_dir)
    runtime = _startup_instance(tmp_path / "config.toml", context)
    await runtime.on_load()
    try:
        assert (managed_dir / "feed_bot.db").is_file()
        assert (await runtime.webui_member("30003", "10001"))["member"]["points"] == 37
        assert "message" in await runtime.webui_points("30003", "10001", 5)
        assert (await plugin.webui_member("30003", "10001"))["member"]["points"] == 37
    finally:
        await runtime.on_unload()

    await runtime.on_load()
    try:
        assert (await runtime.webui_member("30003", "10001"))["member"]["points"] == 42
        assert legacy_path.is_file()
    finally:
        await runtime.on_unload()


@pytest.mark.parametrize("managed", [True, False], ids=["bot-space", "legacy-host"])
@pytest.mark.asyncio
async def test_fresh_install_initializes_only_the_selected_database(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, managed: bool
) -> None:
    legacy_path = tmp_path / "plugin" / "data" / "feed_bot.db"
    managed_path = tmp_path / "bot-space" / "data" / "plugins" / "github.pan-ice.plugins-feed-bot" / "feed_bot.db"
    monkeypatch.setattr(plugin_module, "LEGACY_DB_PATH", legacy_path)
    context = FakeContext()
    if managed:
        context.paths = SimpleNamespace(data_dir=managed_path.parent)
    runtime = _startup_instance(tmp_path / "config.toml", context)
    await runtime.on_load()
    try:
        assert managed_path.is_file() is managed
        assert legacy_path.is_file() is not managed
        assert await runtime.webui_member("30003", "10001") == {"member": None}
    finally:
        await runtime.on_unload()


@pytest.mark.parametrize("source_case", ["corrupt-db", "orphaned-wal", "empty-db", "unrelated-db"])
def test_database_migration_failure_does_not_create_a_replacement(
    tmp_path: Path, source_case: str
) -> None:
    legacy_path = tmp_path / "feed_bot.db"
    remaining_file = legacy_path.with_name("feed_bot.db-wal") if source_case == "orphaned-wal" else legacy_path
    if source_case == "unrelated-db":
        with closing(sqlite3.connect(legacy_path)) as connection:
            connection.execute("CREATE TABLE unrelated (value INTEGER)")
    else:
        remaining_file.write_bytes(b"" if source_case == "empty-db" else b"invalid SQLite data")
    contents = remaining_file.read_bytes()
    managed_path = tmp_path / "managed" / "feed_bot.db"
    database = AsyncDatabase(managed_path, FeedBotConfig())

    with pytest.raises(RuntimeError, match="数据库迁移失败"):
        database.open(legacy_path=legacy_path)

    assert remaining_file.read_bytes() == contents
    assert not database.is_open
    assert not list(managed_path.parent.iterdir())


@pytest.mark.parametrize("source_case", ["latest-backup", "active", "managed", "no-latest-database", "wrong-identity"])
@pytest.mark.asyncio
async def test_plugin_startup_after_webui_directory_replacement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source_case: str
) -> None:
    plugins_dir = tmp_path / "plugins"
    legacy_path = plugins_dir / "feed-bot" / "data" / "feed_bot.db"
    managed_dir = tmp_path / "data" / "plugins" / PLUGIN_ID
    backups_dir = plugins_dir / ".update_backups"
    older_backup = backups_dir / f"{PLUGIN_ID}.20261206120000000000"
    latest_backup = backups_dir / f"{PLUGIN_ID}.20261207120000000000"
    latest_db = latest_backup / "data" / "feed_bot.db"

    def create_backups() -> None:
        _write_probe_group(older_backup / "data" / "feed_bot.db", "older")
        (older_backup / "_manifest.json").write_text(json.dumps({"id": PLUGIN_ID}), encoding="utf-8")
        latest_backup.mkdir()
        manifest_id = "another.feed-plugin" if source_case == "wrong-identity" else PLUGIN_ID
        (latest_backup / "_manifest.json").write_text(json.dumps({"id": manifest_id}), encoding="utf-8")
        if source_case != "no-latest-database":
            _write_probe_group(latest_db, "backup")
        if source_case == "active":
            _write_probe_group(legacy_path, "active")
        if source_case == "managed":
            _write_probe_group(managed_dir / "feed_bot.db", "managed")

    await asyncio.to_thread(create_backups)
    monkeypatch.setattr(plugin_module, "LEGACY_DB_PATH", legacy_path)
    context = FakeContext()
    context.paths = SimpleNamespace(data_dir=managed_dir)
    runtime = _startup_instance(tmp_path / "config.toml", context)

    if source_case == "wrong-identity":
        with pytest.raises(RuntimeError, match="数据库迁移失败"):
            await runtime.on_load()
        assert not (managed_dir / "feed_bot.db").exists()
        return

    await runtime.on_load()
    try:
        expected = {
            "latest-backup": ("backup",),
            "active": ("active",),
            "managed": ("managed",),
            "no-latest-database": None,
        }[source_case]
        assert await runtime.db.fetchone("SELECT group_id FROM feed_groups") == expected
        if source_case != "no-latest-database":
            assert latest_db.is_file()
    finally:
        await runtime.on_unload()


@pytest.mark.asyncio
async def test_old_host_ignores_the_sdk_default_relative_data_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    legacy_path = tmp_path / "plugins" / "feed-bot" / "data" / "feed_bot.db"
    await asyncio.to_thread(_write_probe_group, legacy_path, "legacy")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(plugin_module, "LEGACY_DB_PATH", legacy_path)
    context = PluginContext(plugin_id=PLUGIN_ID)
    runtime = _startup_instance(tmp_path / "config.toml", context)
    await runtime.on_load()
    try:
        assert await runtime.db.fetchone("SELECT group_id FROM feed_groups") == ("legacy",)
        assert not (tmp_path / "data" / "plugins" / PLUGIN_ID / "feed_bot.db").exists()
    finally:
        await runtime.on_unload()


def test_legacy_database_migration_times_out_under_exclusive_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    legacy_path = tmp_path / "legacy.db"
    managed_path = tmp_path / "managed" / "feed_bot.db"
    _write_probe_group(legacy_path, "legacy")
    database = AsyncDatabase(managed_path, FeedBotConfig())
    monkeypatch.setattr(db_module, "_MIGRATION_LOCK_TIMEOUT_SECONDS", 0.15)

    try:
        with ThreadPoolExecutor(max_workers=1) as executor, closing(sqlite3.connect(legacy_path)) as blocker:
            assert blocker.execute("PRAGMA locking_mode=EXCLUSIVE").fetchone() == ("exclusive",)
            blocker.execute("BEGIN EXCLUSIVE")
            task = executor.submit(database.open, legacy_path=legacy_path)
            with pytest.raises(RuntimeError, match="备份超时"):
                task.result(timeout=2)
        assert not managed_path.exists()
        assert not list(managed_path.parent.iterdir())
    finally:
        database.close()


@pytest.mark.skipif(os.name != "nt", reason="Windows uses no-replace rename instead of a hard link")
def test_windows_migration_does_not_require_hard_links(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    legacy_path = tmp_path / "legacy.db"
    _write_probe_group(legacy_path, "legacy")
    managed_path = tmp_path / "managed" / "feed_bot.db"
    database = AsyncDatabase(managed_path, FeedBotConfig())

    def reject_hard_link(source: Path, target: Path) -> None:
        raise OSError("hard links are not supported")

    monkeypatch.setattr(os, "link", reject_hard_link)
    try:
        assert database.open(legacy_path=legacy_path)
        assert managed_path.is_file()
        assert legacy_path.is_file()
    finally:
        database.close()


def test_migration_preserves_a_database_created_before_snapshot_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    legacy_path = tmp_path / "legacy.db"
    _write_probe_group(legacy_path, "legacy")
    managed_path = tmp_path / "managed" / "feed_bot.db"
    write_snapshot = db_module._write_legacy_snapshot

    def write_snapshot_with_competing_writer(source_path: Path, backup_path: Path) -> None:
        write_snapshot(source_path, backup_path)
        _write_probe_group(managed_path, "existing")

    monkeypatch.setattr(db_module, "_write_legacy_snapshot", write_snapshot_with_competing_writer)
    database = AsyncDatabase(managed_path, FeedBotConfig())
    try:
        assert database.open(legacy_path=legacy_path) is None
        with closing(sqlite3.connect(managed_path)) as connection:
            assert connection.execute("SELECT group_id FROM feed_groups").fetchall() == [("existing",)]
    finally:
        database.close()


@pytest.mark.asyncio
async def test_database_close_waits_for_cancelled_transaction(tmp_path: Path) -> None:
    db_path = tmp_path / "feed_bot.db"
    database = AsyncDatabase(db_path, FeedBotConfig())
    await asyncio.to_thread(database.open)
    await database.execute_commit("CREATE TABLE close_probe (value INTEGER)")
    loop = asyncio.get_running_loop()
    transaction_started = asyncio.Event()
    finish_transaction = threading.Event()

    def write(cursor: sqlite3.Cursor) -> None:
        cursor.execute("INSERT INTO close_probe VALUES (1)")
        loop.call_soon_threadsafe(transaction_started.set)
        if not finish_transaction.wait(timeout=5):
            raise TimeoutError("Transaction release timed out")

    transaction_task = asyncio.create_task(database.run_in_transaction(write))
    close_task = None
    try:
        await asyncio.wait_for(transaction_started.wait(), timeout=5)
        transaction_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await transaction_task

        close_task = asyncio.create_task(asyncio.to_thread(database.close))
        _, pending = await asyncio.wait({close_task}, timeout=0.1)
        assert close_task in pending
    finally:
        finish_transaction.set()
        if close_task is None:
            await asyncio.gather(transaction_task, return_exceptions=True)
            await asyncio.to_thread(database.close)
        else:
            await close_task

    await asyncio.to_thread(database.open)
    try:
        assert await database.execute("SELECT value FROM close_probe") == [(1,)]
    finally:
        await asyncio.to_thread(database.close)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("面包", ("面包", 1, None)),
        ("面包 x5", ("面包", 5, None)),
        ("面包 X5", ("面包", 5, None)),
        ("面包 *5", ("面包", 5, None)),
        ("面包 ×5", ("面包", 5, None)),
        ("面包 5", ("面包", 5, None)),
        ("面包 99", ("面包", 99, None)),
        ("面包 100", ("面包", 0, "单次最多操作99个道具")),
        ("面包 -1", ("面包", 0, "数量必须是正整数")),
        ("面包 +1", ("面包", 0, "数量必须是正整数")),
        ("面包 1.5", ("面包", 0, "数量必须是正整数")),
        ("面包 x0", ("面包", 0, "数量必须是正整数")),
        ("面包 x000", ("面包", 0, "数量必须是正整数")),
        ("面包 x100", ("面包", 0, "单次最多操作99个道具")),
        ("面包 x101", ("面包", 0, "单次最多操作99个道具")),
        ("面包 x" + "9" * 5000, ("面包", 0, "单次最多操作99个道具")),
    ],
)
def test_parse_item_request(raw: str, expected: tuple[str, int, str | None]) -> None:
    assert parse_item_request(raw) == expected


async def _seed_user_and_item(
    plugin: PluginHarness,
    *,
    points: int = 100,
    inventory: int = 0,
    satiety_bonus: float = 10.0,
) -> None:
    now = time.time()
    await plugin.db.execute_commit(
        """
        INSERT INTO users (user_id, nickname, points, total_sign_days,
                           consecutive_sign_days, last_sign_time,
                           total_feed_count, created_at)
        VALUES ('group:user', '测试用户', ?, 0, 0, 0, 0, ?)
        """,
        (points, now),
    )
    await plugin.db.execute_commit(
        """
        INSERT INTO shop_items (name, emoji, description, price, satiety_bonus,
                                scope, group_id, is_on_sale, created_at)
        VALUES ('面包', '🍞', '', 10, ?, 'global', '', 1, ?)
        """,
        (satiety_bonus, now),
    )
    if inventory > 0:
        await plugin.db.execute_commit(
            "INSERT INTO user_inventory (user_id, item_id, quantity) VALUES ('group:user', 1, ?)",
            (inventory,),
        )


@pytest.mark.asyncio
async def test_batch_buy_is_atomic(plugin: PluginHarness) -> None:
    await _seed_user_and_item(plugin, points=100)

    result = await plugin.handle_buy(
        stream_id="stream",
        user_id="user",
        group_id="group",
        matched_groups={"item_request": "面包 x5"},
    )

    assert result == (True, "购买面包 x5", True)
    assert await plugin.db.fetchone(
        "SELECT points FROM users WHERE user_id = 'group:user'"
    ) == (50,)
    assert await plugin.db.fetchone(
        "SELECT quantity FROM user_inventory WHERE user_id = 'group:user' AND item_id = 1"
    ) == (5,)

    failed = await plugin.handle_buy(
        stream_id="stream",
        user_id="user",
        group_id="group",
        matched_groups={"item_request": "面包 x6"},
    )

    assert failed == (False, "积分不足", True)
    assert await plugin.db.fetchone(
        "SELECT points FROM users WHERE user_id = 'group:user'"
    ) == (50,)
    assert await plugin.db.fetchone(
        "SELECT quantity FROM user_inventory WHERE user_id = 'group:user' AND item_id = 1"
    ) == (5,)


@pytest.mark.asyncio
async def test_batch_feed_truncates_to_satiety_capacity(plugin: PluginHarness) -> None:
    await _seed_user_and_item(plugin, inventory=5, satiety_bonus=10.0)
    await plugin.db.set_satiety(85.0, "group")

    result = await plugin.handle_feed(
        stream_id="stream",
        user_id="user",
        group_id="group",
        message={"message_info": {"user_info": {"user_nickname": "测试用户"}}},
        matched_groups={"item_request": "面包 x5"},
    )

    assert result == (True, "投喂面包 x2", True)
    assert await plugin.db.fetchone(
        "SELECT quantity FROM user_inventory WHERE user_id = 'group:user' AND item_id = 1"
    ) == (3,)
    assert await plugin.db.fetchone(
        "SELECT total_feed_count FROM users WHERE user_id = 'group:user'"
    ) == (2,)
    assert await plugin.db.fetchone(
        "SELECT quantity, reply_text FROM feed_records WHERE user_id = 'group:user'"
    ) == (2, "好吃！")
    satiety = await plugin.db.fetchone(
        "SELECT satiety FROM feed_groups WHERE group_id = 'group'"
    )
    assert satiety is not None
    assert satiety[0] == pytest.approx(100.0)


@pytest.mark.asyncio
async def test_batch_feed_inventory_shortage_rolls_back(plugin: PluginHarness) -> None:
    await _seed_user_and_item(plugin, inventory=2, satiety_bonus=10.0)
    await plugin.db.set_satiety(50.0, "group")

    result = await plugin.handle_feed(
        stream_id="stream",
        user_id="user",
        group_id="group",
        matched_groups={"item_request": "面包 x3"},
    )

    assert result == (False, "库存不足", True)
    assert await plugin.db.fetchone(
        "SELECT quantity FROM user_inventory WHERE user_id = 'group:user' AND item_id = 1"
    ) == (2,)
    assert await plugin.db.fetchone(
        "SELECT total_feed_count FROM users WHERE user_id = 'group:user'"
    ) == (0,)
    assert await plugin.db.fetchone("SELECT COUNT(*) FROM feed_records") == (0,)
    satiety = await plugin.db.fetchone(
        "SELECT satiety FROM feed_groups WHERE group_id = 'group'"
    )
    assert satiety is not None
    assert satiety[0] == pytest.approx(50.0)


@pytest.mark.asyncio
async def test_sign_in_uses_db_override(plugin: PluginHarness) -> None:
    await _seed_user_and_item(plugin, points=0)

    # 默认基础积分 10
    result = await plugin.handle_sign_in(
        stream_id="stream", user_id="user", group_id="group"
    )
    assert result == (True, "签到获得10积分", True)
    assert await plugin.db.fetchone(
        "SELECT points FROM users WHERE user_id = 'group:user'"
    ) == (10,)

    # Bot管理员私聊设置基础积分后，下一次签到使用持久化覆盖值
    setting_result = await plugin.handle_admin_set_sign_points(
        stream_id="stream",
        user_id="bot-admin",
        matched_groups={"value": "20"},
    )
    assert setting_result == (True, "设置签到积分20", True)
    assert await plugin.db.get_setting("sign_base_points") == "20"
    assert plugin.config.sign.base_points == 10
    await plugin.db.execute_commit(
        "UPDATE users SET last_sign_time = ? WHERE user_id = 'group:user'",
        (time.time() - 86400,),
    )
    result = await plugin.handle_sign_in(
        stream_id="stream", user_id="user", group_id="group"
    )
    # 基础20 + 连续签到奖励5 = 25
    assert result == (True, "签到获得25积分", True)
    assert await plugin.db.fetchone(
        "SELECT points FROM users WHERE user_id = 'group:user'"
    ) == (35,)
    assert "基础20 + 连续奖励5" in plugin.ctx.send.messages[-1][0]


@pytest.mark.asyncio
async def test_set_sign_points_requires_bot_admin_private_chat(
    plugin: PluginHarness,
) -> None:
    group_result = await plugin.handle_admin_set_sign_points(
        stream_id="stream",
        user_id="bot-admin",
        group_id="group",
        matched_groups={"value": "20"},
    )
    assert group_result == (False, "非私聊", True)

    user_result = await plugin.handle_admin_set_sign_points(
        stream_id="stream",
        user_id="user",
        matched_groups={"value": "20"},
    )
    assert user_result == (False, "非管理员", True)
    assert await plugin.db.get_setting("sign_base_points") is None


@pytest.mark.asyncio
async def test_set_sign_points_validates_input_range(plugin: PluginHarness) -> None:
    invalid_result = await plugin.handle_admin_set_sign_points(
        stream_id="stream",
        user_id="bot-admin",
        matched_groups={"value": "abc"},
    )
    assert invalid_result == (False, "数值格式错误", True)

    overflow_result = await plugin.handle_admin_set_sign_points(
        stream_id="stream",
        user_id="bot-admin",
        matched_groups={"value": str(MAX_SIGN_BASE_POINTS + 1)},
    )
    assert overflow_result == (False, "数值超出范围", True)
    assert await plugin.db.get_setting("sign_base_points") is None

    boundary_result = await plugin.handle_admin_set_sign_points(
        stream_id="stream",
        user_id="bot-admin",
        matched_groups={"value": str(MAX_SIGN_BASE_POINTS)},
    )
    assert boundary_result == (
        True,
        f"设置签到积分{MAX_SIGN_BASE_POINTS}",
        True,
    )
    assert await plugin.db.get_setting("sign_base_points") == str(
        MAX_SIGN_BASE_POINTS
    )


@pytest.mark.asyncio
async def test_sign_in_rejects_invalid_persisted_override(
    plugin: PluginHarness,
) -> None:
    await plugin.db.set_setting("sign_base_points", "invalid")

    with pytest.raises(ValueError, match="sign_base_points 不是整数"):
        await plugin.handle_sign_in(
            stream_id="stream", user_id="user", group_id="group"
        )


@pytest.mark.asyncio
async def test_get_satiety_initializes_admin_only_group(plugin: PluginHarness) -> None:
    await plugin.db.set_group_admins("group", ["group-admin"])

    satiety = await plugin.db.get_satiety("group")

    assert satiety == pytest.approx(plugin.config.bot_attr.initial_satiety)
    row = await plugin.db.fetchone(
        "SELECT satiety, last_decay_time, group_admin_users "
        "FROM feed_groups WHERE group_id = 'group'"
    )
    assert row is not None
    assert row[0] == pytest.approx(plugin.config.bot_attr.initial_satiety)
    assert row[1] > 0
    assert row[2] == "group-admin"


@pytest.mark.asyncio
async def test_command_grant_survives_database_reopen_with_empty_config(
    plugin: PluginHarness,
) -> None:
    result = await plugin.handle_admin_grant(
        stream_id="stream",
        user_id="bot-admin",
        matched_groups={"group_id": "new-group", "target_user": "group-admin"},
    )

    assert result == (True, "授权群管理员group-admin", True)
    assert plugin._is_group_enabled("new-group")

    plugin._enabled_groups.clear()
    plugin.db.close()
    plugin.db.open()
    await plugin.db.initialize_group_admins_from_config(FeedBotConfig())
    plugin._enabled_groups = await plugin.db.get_enabled_group_ids()

    assert plugin._is_group_enabled("new-group")
    assert await plugin.db.get_group_admins("new-group") == ["group-admin"]

    plugin.ctx.send.messages.clear()
    list_result = await plugin.handle_admin_list_groups(
        stream_id="stream",
        user_id="bot-admin",
    )
    assert list_result == (True, "群列表", True)
    assert "群 new-group：group-admin" in plugin.ctx.send.messages[-1][0]


@pytest.mark.asyncio
async def test_config_reload_does_not_overwrite_command_authorization(
    plugin: PluginHarness,
) -> None:
    initial_config = FeedBotConfig()
    initial_config.filter.group_admins = [
        GroupAdminEntry(group_id="group", admin_users="configured-admin")
    ]
    await plugin.db.initialize_group_admins_from_config(initial_config)
    plugin._enabled_groups = await plugin.db.get_enabled_group_ids()

    await plugin.handle_admin_grant(
        stream_id="stream",
        user_id="bot-admin",
        matched_groups={"group_id": "group", "target_user": "runtime-admin"},
    )
    await plugin.handle_admin_revoke(
        stream_id="stream",
        user_id="bot-admin",
        matched_groups={"group_id": "group", "target_user": "configured-admin"},
    )

    plugin.db.close()
    plugin.db.open()
    await plugin.db.initialize_group_admins_from_config(initial_config)
    plugin._enabled_groups = await plugin.db.get_enabled_group_ids()

    assert plugin._is_group_enabled("group")
    assert await plugin.db.get_group_admins("group") == ["runtime-admin"]


@pytest.mark.asyncio
async def test_satiety_data_does_not_enable_unapproved_group(
    plugin: PluginHarness,
) -> None:
    await plugin.db.set_satiety(50, "data-only-group")
    plugin._enabled_groups = await plugin.db.get_enabled_group_ids()

    assert not plugin._is_group_enabled("data-only-group")

    config = FeedBotConfig()
    config.filter.group_admins = [
        GroupAdminEntry(group_id="data-only-group", admin_users="group-admin")
    ]
    await plugin.db.initialize_group_admins_from_config(config)
    plugin._enabled_groups = await plugin.db.get_enabled_group_ids()

    assert plugin._is_group_enabled("data-only-group")
    assert await plugin.db.get_group_admins("data-only-group") == ["group-admin"]


@pytest.mark.asyncio
async def test_legacy_group_receives_configured_admin_during_schema_migration(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "legacy_feed_bot.db"
    legacy_db = sqlite3.connect(db_path)
    legacy_db.execute(
        """
        CREATE TABLE feed_groups (
            group_id TEXT PRIMARY KEY,
            enabled INTEGER NOT NULL DEFAULT 1,
            satiety REAL NOT NULL DEFAULT -1,
            last_seek_feed_time REAL NOT NULL DEFAULT 0,
            created_at REAL NOT NULL
        )
        """
    )
    legacy_db.execute(
        "INSERT INTO feed_groups (group_id, enabled, satiety, last_seek_feed_time, created_at) "
        "VALUES ('legacy-group', 1, 50, 0, ?)",
        (time.time(),),
    )
    legacy_db.execute(
        "INSERT INTO feed_groups (group_id, enabled, satiety, last_seek_feed_time, created_at) "
        "VALUES ('data-only-group', 1, 50, 0, ?)",
        (time.time(),),
    )
    legacy_db.commit()
    legacy_db.close()

    config = FeedBotConfig()
    config.filter.group_admins = [
        GroupAdminEntry(group_id="legacy-group", admin_users="configured-admin")
    ]
    database = AsyncDatabase(db_path, config)
    database.open()
    try:
        assert await database.get_group_admins("legacy-group") == ["configured-admin"]
        assert await database.get_enabled_group_ids() == {"legacy-group"}
    finally:
        database.close()


@pytest.mark.asyncio
async def test_feed_rules_separates_group_only_commands(plugin: PluginHarness) -> None:
    result = await plugin.handle_feed_rules(
        stream_id="stream", user_id="user", group_id=""
    )

    assert result == (True, "投喂规则", True)
    content = plugin.ctx.send.messages[-1][0]
    assert "通用指令：" in content
    assert "群聊指令：" in content


def test_config_schema_uses_chinese_labels() -> None:
    schema = FeedBotConfig.model_json_schema(by_alias=False)
    fields = schema["$defs"]["BotAttrConfig"]["properties"]

    assert fields["initial_satiety"]["label"] == "初始饱食度"
    assert fields["mute_commands"]["label"] == "全局指令静默"
    assert fields["mute_commands"]["default"] is False
    assert fields["seek_feed_messages"]["label"] == "求投喂文案"
    assert schema["$defs"]["SignConfig"]["properties"]["base_points"]["label"] == "默认签到基础积分"
    assert schema["$defs"]["SignConfig"]["properties"]["max_sign_points"]["label"] == "单次签到积分上限"


def test_plugin_and_config_versions_are_synchronized() -> None:
    manifest = json.loads((PLUGIN_DIR / "_manifest.json").read_text(encoding="utf-8"))

    assert manifest["version"] == "1.7.0"
    assert FeedBotConfig().plugin.config_version == manifest["version"]


def test_sdk_normalizes_legacy_sign_in_cap_without_losing_its_value() -> None:
    instance = plugin_module.FeedBotPlugin()
    raw = {"plugin": {"config_version": "1.5.0"}, "sign": {"base_points": 8, "max_consecutive_bonus": 37}}
    normalized, changed = instance.normalize_plugin_config(raw)

    assert changed
    assert normalized["sign"] == {"base_points": 8, "consecutive_bonus": 5, "max_sign_points": 37}


def test_webui_declares_only_registered_private_apis() -> None:
    manifest = json.loads((PLUGIN_DIR / "webui.json").read_text(encoding="utf-8"))
    instance = plugin_module.FeedBotPlugin()
    registered = {
        component["name"]: component
        for component in collect_components(instance)
        if component["type"] == ComponentType.API.value
    }
    (page,) = manifest["pages"]
    assert (PLUGIN_DIR / page["entry"]).is_file()
    assert page["actions"]["group_authorization"]["confirmation"]
    bindings = [*page["queries"].values(), *page["actions"].values()]
    assert {binding["api"] for binding in bindings} == set(registered)
    for binding in bindings:
        metadata = registered[binding["api"]]["metadata"]
        assert metadata["public"] is False
        handler = getattr(instance, metadata["handler_name"])
        parameters = binding.get("parameters", {})
        assert set(signature(handler).parameters) == set(parameters)
        for name, parameter in signature(handler).parameters.items():
            assert parameters[name].get("required", False) == (parameter.default is Parameter.empty)
    for action in ("archive_item", "points", "reset_sign", "save_settings", "grant", "revoke", "qq_admin_management"):
        assert page["actions"][action]["confirmation"]


@pytest.mark.asyncio
async def test_webui_and_qq_share_shops_and_player_state(plugin: PluginHarness) -> None:
    assert "message" in await plugin.webui_grant("group", "manager")
    assert plugin._is_group_enabled("group")
    assert "message" in await plugin.webui_add_item("面包", 6, -2.5, emoji="🍞")
    await plugin.db.set_sign_base_points(100)
    added = await plugin.handle_admin_group_add_item(
        stream_id="stream", user_id="manager", group_id="group",
        matched_groups={"name": "面包", "price": "10", "rest": "🍞 饱食度10"},
    )
    assert added[0] is True
    assert "error" in await plugin.webui_add_item("面包", 9, 2, group_id="group")

    (local_item,) = (await plugin.webui_shop(group_id="group"))["rows"]
    (global_item,) = (await plugin.webui_shop())["rows"]
    assert global_item["bonus"] == -2.5
    assert "error" in await plugin.webui_archive_item(local_item["id"], "面包")
    assert "error" in await plugin.webui_item_bonus(global_item["id"], "面包", 8, group_id="group")
    assert "message" in await plugin.webui_item_bonus(local_item["id"], "面包", 10.5, group_id="group")

    assert await plugin.handle_sign_in(stream_id="stream", user_id="user", group_id="group") == (
        True, "签到获得50积分", True
    )
    assert await plugin.handle_sign_in(stream_id="private", user_id="user") == (True, "签到获得50积分", True)
    assert (await plugin.handle_buy(
        stream_id="stream", user_id="user", group_id="group", matched_groups={"item_request": "面包 x5"},
    )) == (True, "购买面包 x5", True)
    assert "message" in await plugin.webui_archive_item(local_item["id"], "面包", group_id="group")
    assert (await plugin.webui_shop(group_id="group"))["rows"] == []
    (archived,) = (await plugin.webui_shop(group_id="group", show_archived=True))["rows"]
    assert not archived["on_sale"]
    assert (await plugin.db.find_shop_item("面包", "group"))["item_id"] == global_item["id"]
    assert "message" in await plugin.webui_add_item("面包", 9, -5, group_id="group")
    assert "error" in await plugin.webui_archive_item(local_item["id"], "面包", group_id="group")

    plugin.config.bot_attr.satiety_decay_rate = 0
    assert "message" in await plugin.webui_satiety("group", 85)
    assert (await plugin.handle_feed(
        stream_id="stream", user_id="user", group_id="group",
        message={"message_info": {"user_info": {"user_nickname": "测试用户"}}},
        matched_groups={"item_request": "面包 x5"},
    )) == (True, "投喂面包 x2", True)
    member = await plugin.webui_member("user", "group")
    assert member["member"]["points"] == 0
    assert member["member"]["signs"] == 1
    assert member["bag"]["rows"][0]["quantity"] == 3
    assert member["bag"]["rows"][0]["bonus"] == 10.5
    assert member["history"]["rows"][0]["reply"] == "好吃！"
    assert (await plugin.webui_member("user"))["member"]["points"] == 50
    assert (await plugin.webui_member("user", "other"))["member"] is None
    overview = await plugin.webui_group("group")
    assert overview["satiety"] == 100
    assert overview["points"][0]["value"] == 0
    assert overview["feeds"][0]["value"] == 2
    assert overview["history"]["rows"][0]["user_id"] == "user"


@pytest.mark.asyncio
async def test_webui_admin_permissions_and_read_only_overview(plugin: PluginHarness) -> None:
    assert (await plugin.webui_info())["groups"][0]["name"] == "其它群"
    assert (await plugin.webui_group("other"))["satiety"] == plugin.config.bot_attr.initial_satiety
    assert await plugin.db.list_groups() == []

    assert "message" in await plugin.webui_grant("group", "bot-admin")
    assert "message" in await plugin.webui_grant("group", "manager")
    assert "error" in await plugin.webui_revoke("group", "bot-admin")
    assert "message" in await plugin.webui_revoke("group", "manager")
    assert not await plugin._is_group_admin("group", "manager")
    assert plugin._is_group_enabled("group")
    assert "error" in await plugin.webui_grant("group", "first,second")
    assert "error" in await plugin.webui_points("group:user", "other", 40)
    assert "message" in await plugin.webui_points("first-user", "group", 40)
    assert (await plugin.handle_sign_in(stream_id="stream", user_id="first-user", group_id="group"))[0]
    assert "message" in await plugin.webui_reset_sign("first-user", "group")
    assert "error" in await plugin.webui_reset_sign("first-user", "other")
    profile = (await plugin.webui_member("first-user", "group"))["member"]
    assert (profile["points"], profile["signs"], profile["streak"], profile["last_sign"]) == (50, 0, 0, 0)

    plugin.db.close()
    plugin.db.open()
    assert await plugin.db.list_groups() == [("group", True, False, ["bot-admin"], None)]


@pytest.mark.asyncio
async def test_webui_group_authorization_persists_without_losing_data(plugin: PluginHarness) -> None:
    group_id = "10001"
    plugin.config.bot_attr.quiet_hours = ""
    assert "error" in await plugin.webui_group_authorization("", True)
    await plugin.db.set_satiety(50, group_id)
    for suspended in (True, False):
        assert "error" in await plugin.webui_group_authorization(group_id, suspended)
    assert await plugin.db.get_enabled_group_ids() == set()

    assert "message" in await plugin.webui_grant(group_id, "manager")
    assert "message" in await plugin.webui_qq_admin_management(group_id, "allow")
    overrides = {"base_points": 12, "satiety_decay_rate": 0}
    assert "message" in await plugin.webui_save_group_rules(group_id, overrides)
    assert "message" in await plugin.webui_add_item("面包", 5, 7)
    assert "message" in await plugin.webui_points("user", group_id, 30)
    command = {"stream_id": "stream", "user_id": "user", "group_id": group_id, "matched_groups": {"item_request": "面包 x2"}}
    assert await plugin.handle_buy(**command) == (True, "购买面包 x2", True)
    command["matched_groups"] = {"item_request": "面包"}
    assert await plugin.handle_feed(**command) == (True, "投喂面包 x1", True)
    member_before = await plugin.webui_member("user", group_id)

    assert "message" in await plugin.webui_group_authorization(group_id, True)
    assert not plugin._is_group_enabled(group_id)
    assert not await plugin.db.qq_admin_management_enabled(group_id)
    assert "error" in await plugin.webui_grant(group_id, "new-manager")
    assert await plugin.handle_admin_grant(
        user_id="bot-admin", matched_groups={"group_id": group_id, "target_user": "new-manager"},
    ) == (False, "群投喂已停用", True)

    plugin.config.filter.group_admins = [GroupAdminEntry(group_id=group_id, admin_users="config-manager")]
    await plugin.db.reload_config(plugin.config)
    await plugin.db.initialize_group_admins_from_config(plugin.config)
    assert await plugin.db.get_enabled_group_ids() == set()
    plugin.db.close()
    plugin.db.open()
    await plugin.db.initialize_group_admins_from_config(plugin.config)
    plugin._enabled_groups = await plugin.db.get_enabled_group_ids()
    stopped_group = next(group for group in (await plugin.webui_info())["groups"] if group["id"] == group_id)
    assert stopped_group == {
        "id": group_id, "name": "", "enabled": False, "suspended": True,
        "admins": ["manager"], "qq_admin_management": False, "qq_admin_management_override": True,
    }
    assert await plugin.handle_sign_in(user_id="user", group_id=group_id) == (True, None, True)
    assert (await plugin.webui_group(group_id))["group_rules"]["overrides"] == overrides
    assert await plugin.webui_member("user", group_id) == member_before

    assert "message" in await plugin.webui_group_authorization(group_id, False)
    assert plugin._is_group_enabled(group_id)
    assert await plugin.db.get_enabled_group_ids() == {group_id}
    assert await plugin.db.qq_admin_management_enabled(group_id)
    assert await plugin.db.get_group_admins(group_id) == ["manager"]
    assert await plugin.handle_sign_in(user_id="user", group_id=group_id) == (True, "签到获得12积分", True)


@pytest.mark.asyncio
async def test_webui_and_qq_can_update_a_group_concurrently(plugin: PluginHarness) -> None:
    await asyncio.gather(
        plugin.webui_grant("group", "web-admin"),
        plugin.handle_admin_grant(
            user_id="bot-admin", matched_groups={"group_id": "group", "target_user": "qq-admin"},
        ),
        plugin.webui_points("user", "group", 35),
        plugin.db.ensure_user("user", "群昵称", "group"),
    )

    assert set(await plugin.db.get_group_admins("group")) == {"web-admin", "qq-admin"}
    member = (await plugin.webui_member("user", "group"))["member"]
    assert (member["name"], member["points"]) == ("群昵称", 35)


def test_config_localization_preserves_the_original_toml(tmp_path: Path) -> None:
    config_path = tmp_path / "config.toml"
    raw = (
        '# 管理员手写备注\n[plugin] # operator comment\nenabled = true\nconfig_version = "1.4.0"\n'
        '\n[sign]\nbase_points = 19 # operator value\n\n[[filter.group_admins]]\ngroup_id = "10001"\nadmin_users = "20001"\n'
        '\n[other]\nuntouched = "user value"\n'
    )
    config_path.write_text(raw, encoding="utf-8")
    config_file = plugin_module.FeedConfigFile(config_path)

    config_file.localize()
    localized = config_path.read_text(encoding="utf-8")
    assert tomllib.loads(localized) == tomllib.loads(raw)
    assert "# 管理员手写备注" in localized
    assert "[plugin] # operator comment | 插件基础" in localized
    assert "base_points = 19 # operator value | 默认签到基础积分" in localized
    assert 'group_id = "10001" # 群号' in localized

    config_file.localize()
    assert config_path.read_text(encoding="utf-8") == localized


@pytest.mark.asyncio
async def test_webui_settings_write_toml_and_reload_without_overwriting_runtime_group_admins(
    plugin: PluginHarness,
) -> None:
    path = plugin.config_file.path
    path.write_text(
        '[plugin]\nenabled = true\nconfig_version = "1.4.0"\n'
        '\n[sign]\nbase_points = 10 # preserve this\nmax_consecutive_bonus = 37\n\n[llm]\nmodel = "old-task"\n'
        '\n[[filter.group_admins]]\ngroup_id = "10001"\nadmin_users = "20001" # operator group note\n'
        '\n[other]\nkeep = true\n',
        encoding="utf-8",
    )
    await plugin.db.set_sign_base_points(0)
    await plugin.db.add_group_admin("10001", "already-authorized")
    snapshot = await plugin.webui_settings()
    assert snapshot["sign_override"] == 0
    assert snapshot["values"]["llm"]["model"] == "old-task"
    assert snapshot["values"]["bot_attr"]["mute_commands"] is False
    assert snapshot["values"]["sign"]["max_sign_points"] == 37
    assert snapshot["values"]["filter"]["qq_admin_management"] is False

    result = await plugin.webui_save_settings(snapshot["revision"], {
        "admin": {"admin_users": ["32100"]},
        "sign": {"consecutive_bonus": 6, "max_sign_points": 29},
        "bot_attr": {
            "quiet_hours": "22:00-07:30", "mute_commands": True, "seek_feed_messages": ["第一行\n第二行", "想吃面包"]
        },
        "llm": {"enabled": False, "model": "reply-task", "temperature": 0.4},
        "filter": {"qq_admin_management": True, "group_admins": [
            {"group_id": "10001", "admin_users": "22222"}, {"group_id": "10002", "admin_users": "33333，44444"},
        ]},
    })
    assert "message" in result
    saved_text = path.read_text(encoding="utf-8")
    saved = tomllib.loads(saved_text)
    assert saved["bot_attr"] == {
        "quiet_hours": "22:00-07:30", "mute_commands": True, "seek_feed_messages": ["第一行\n第二行", "想吃面包"]
    }
    assert saved["admin"]["admin_users"] == ["32100"]
    assert saved["sign"] == {"base_points": 10, "consecutive_bonus": 6, "max_sign_points": 29}
    assert saved["llm"] == {"model": "reply-task", "enabled": False, "temperature": 0.4}
    assert saved["filter"]["qq_admin_management"] is True
    assert saved["other"] == {"keep": True}
    assert "operator group note" in saved_text
    assert "# 全局安静时段" in saved_text
    assert "mute_commands = true # 全局指令静默" in saved_text
    assert "qq_admin_management = true # 全局默认允许 QQ 群主和管理员管理投喂" in saved_text
    assert "max_sign_points = 29 # 单次签到积分上限" in saved_text
    assert await plugin.db.get_sign_points_override() == 0

    current = await plugin.webui_settings()
    result = await plugin.webui_save_settings(current["revision"], {"sign": {"base_points": 20}})
    assert "message" in result
    assert await plugin.db.get_sign_points_override() is None

    running_plugin = plugin_module.FeedBotPlugin()
    running_plugin.db = plugin.db
    running_plugin.config_file = plugin.config_file
    running_plugin._set_context(plugin.ctx)
    raw_config = tomllib.loads(path.read_text(encoding="utf-8"))
    running_plugin.set_plugin_config(raw_config)
    await running_plugin.on_config_update("self", raw_config, FeedBotConfig().plugin.config_version)

    assert running_plugin._is_bot_admin("32100")
    assert running_plugin.config.bot_attr.quiet_hours == "22:00-07:30"
    assert running_plugin.db.config.bot_attr.mute_commands is True
    assert running_plugin.db.config.filter.qq_admin_management is True
    assert await running_plugin.db.qq_admin_management_enabled("10001")
    assert running_plugin.db.config.sign.max_sign_points == 29
    assert await running_plugin.db.get_group_admins("10001") == ["already-authorized"]
    assert await running_plugin.db.get_group_admins("10002") == ["33333", "44444"]
    assert (await running_plugin.handle_sign_in(user_id="user", group_id="10002"))[1] == "签到获得20积分"


@pytest.mark.asyncio
async def test_webui_settings_reject_stale_or_invalid_edits_without_touching_file_or_sign_override(
    plugin: PluginHarness,
) -> None:
    path = plugin.config_file.path
    path.write_text('[plugin]\nconfig_version = "1.4.0"\n[sign]\nbase_points = 10\n', encoding="utf-8")
    snapshot = await plugin.webui_settings()
    external_edit = path.read_text(encoding="utf-8").replace("base_points = 10", "base_points = 25")
    path.write_text(external_edit, encoding="utf-8")
    await plugin.db.set_sign_base_points(32)
    assert "刷新" in (await plugin.webui_save_settings(snapshot["revision"], {"sign": {"base_points": 12}}))["error"]

    revision = (await plugin.webui_settings())["revision"]
    assert "安静时段" in (await plugin.webui_save_settings(revision, {"bot_attr": {"quiet_hours": "29:00-08:00"}}))["error"]
    assert "签到基础积分" in (
        await plugin.webui_save_settings(revision, {"sign": {"base_points": MAX_SIGN_BASE_POINTS + 1}})
    )["error"]
    assert "不可编辑" in (await plugin.webui_save_settings(revision, {"plugin": {"config_version": "9.9.9"}}))["error"]
    assert path.read_text(encoding="utf-8") == external_edit
    assert await plugin.db.get_sign_points_override() == 32

    result = await plugin.webui_save_settings(revision, {}, apply_sign_default=True)
    assert "message" in result
    assert await plugin.db.get_sign_points_override() is None
    assert (await plugin.webui_settings())["values"]["sign"]["base_points"] == 25


@pytest.mark.parametrize(
    ("command", "value"),
    [
        ("/投喂管理 签到积分", None),
        ("/投喂管理 签到积分 abc", "abc"),
        ("/投喂管理 签到积分 -1", "-1"),
        ("/投喂管理 签到积分 20", "20"),
    ],
)
def test_set_sign_points_command_captures_raw_value(
    command: str, value: str | None
) -> None:
    matched = re.fullmatch(SET_SIGN_POINTS_COMMAND_PATTERN, command)

    assert matched is not None
    assert matched.group("value") == value


@pytest.mark.asyncio
async def test_webui_group_rules_save_inherit_and_persist(plugin: PluginHarness) -> None:
    await plugin.db.set_sign_base_points(27)
    overrides = {
        "base_points": 0,
        "initial_satiety": 0,
        "satiety_decay_rate": 0,
        "seek_feed_threshold": 0,
        "seek_feed_cooldown": 0,
        "quiet_hours": "",
        "mute_commands": True,
    }
    assert "message" in await plugin.webui_save_group_rules("group", overrides)
    assert await plugin.db.execute("SELECT group_id FROM feed_groups") == []
    assert await plugin.db.get_enabled_group_ids() == set()
    assert await plugin.db.list_groups() == [("group", False, False, [], None)]
    assert not plugin.config_file.path.exists()

    plugin.db.close()
    plugin.db.open()
    group = await plugin.webui_group("group")
    assert group["satiety"] == 0
    assert group["group_rules"]["overrides"] == overrides
    assert group["group_rules"]["effective"]["base_points"] == 0
    assert group["group_rules"]["defaults"]["base_points"] == 27
    assert not group["group_rules"]["quiet_configured"]
    assert not group["group_rules"]["quiet_now"]
    assert not await plugin.db.should_ignore_group_commands("group")
    assert await plugin.db.execute("SELECT group_id FROM feed_groups") == []

    other = await plugin.webui_group("other")
    assert other["satiety"] == plugin.config.bot_attr.initial_satiety
    assert other["group_rules"]["effective"]["base_points"] == 27
    assert other["group_rules"]["effective"]["quiet_hours"] == plugin.config.bot_attr.quiet_hours
    assert not other["group_rules"]["effective"]["mute_commands"]

    assert "message" in await plugin.webui_save_group_rules("group", {})
    restored = await plugin.webui_group("group")
    assert restored["group_rules"]["effective"] == other["group_rules"]["effective"]
    assert restored["group_rules"]["overrides"] == {}
    assert restored["satiety"] == other["satiety"]
    assert await plugin.db.list_groups() == []


@pytest.mark.parametrize(
    "overrides",
    [
        {"quiet_hours": "24:00-08:00"},
        {"satiety_decay_rate": -1},
        {"seek_feed_cooldown": float("inf")},
        {"base_points": True},
        {"base_points": MAX_SIGN_BASE_POINTS + 1},
        {"max_sign_points": -1},
        {"enabled": True},
    ],
)
@pytest.mark.asyncio
async def test_webui_group_rules_reject_invalid_values(plugin: PluginHarness, overrides: dict[str, Any]) -> None:
    assert "message" in await plugin.webui_save_group_rules("group", {"base_points": 12})
    assert "error" in await plugin.webui_save_group_rules("group", overrides)
    assert (await plugin.db.get_group_rules("group")).base_points == 12


@pytest.mark.asyncio
async def test_group_sign_in_caps_total_and_previews_next_reward(
    plugin: PluginHarness, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = datetime(2026, 12, 4, 12)
    monkeypatch.setattr(commands_user, "time", SimpleNamespace(time=now.timestamp))
    await plugin.db.set_sign_base_points(20)
    assert "message" in await plugin.webui_save_group_rules(
        "group", {"base_points": 8, "consecutive_bonus": 7, "max_sign_points": 18}
    )
    await _seed_user_and_item(plugin, points=0)
    yesterday = now - timedelta(days=1)
    await plugin.db.execute_commit(
        "UPDATE users SET last_sign_time = ?, consecutive_sign_days = 1 WHERE user_id = 'group:user'",
        (yesterday.timestamp(),),
    )

    assert await plugin.handle_sign_in(user_id="user", group_id="group") == (True, "签到获得15积分", True)
    content = plugin.ctx.send.messages[-1][0]
    assert "基础8 + 连续奖励7" in content
    assert "明天继续签到预计获得 18 积分（含连续奖励 10）" in content
    await plugin.db.execute_commit(
        "UPDATE users SET last_sign_time = ? WHERE user_id = 'group:user'",
        (yesterday.timestamp(),),
    )
    assert await plugin.handle_sign_in(user_id="user", group_id="group") == (True, "签到获得18积分", True)
    assert "基础8 + 连续奖励10" in plugin.ctx.send.messages[-1][0]
    assert await plugin.db.fetchone("SELECT points FROM users WHERE user_id = 'group:user'") == (33,)
    assert await plugin.handle_sign_in(user_id="user", group_id="other") == (True, "签到获得20积分", True)
    assert await plugin.handle_sign_in(user_id="user") == (True, "签到获得20积分", True)


@pytest.mark.parametrize("cap", [0, 12])
@pytest.mark.asyncio
async def test_global_sign_in_cap_applies_even_if_base_exceeds_it(plugin: PluginHarness, cap: int) -> None:
    plugin.config.sign.max_sign_points = cap
    await plugin.db.set_sign_base_points(20)
    await _seed_user_and_item(plugin, points=50)

    assert await plugin.handle_sign_in(user_id="user", group_id="group") == (True, f"签到获得{cap}积分", True)
    assert f"基础{cap} + 连续奖励0" in plugin.ctx.send.messages[-1][0]
    assert await plugin.db.fetchone(
        "SELECT points, total_sign_days FROM users WHERE user_id = 'group:user'"
    ) == (50 + cap, 1)


@pytest.mark.asyncio
async def test_group_decay_agrees_across_batch_status_and_feeding(
    plugin: PluginHarness, monkeypatch: pytest.MonkeyPatch
) -> None:
    timestamp = 10_000.0
    clock = SimpleNamespace(time=lambda: timestamp)
    monkeypatch.setattr(db_module, "time", clock)
    monkeypatch.setattr(commands_user, "time", clock)
    plugin.config.bot_attr.satiety_decay_rate = 2
    await plugin.db.set_group_admins("group", ["manager"])
    assert "message" in await plugin.webui_save_group_rules(
        "group", {"satiety_decay_rate": 10, "initial_satiety": 80}
    )
    assert await plugin.db.get_satiety("group") == 80
    assert await plugin.db.get_group_admins("group") == ["manager"]
    await plugin.db.set_satiety(80, "other")

    timestamp += 3600
    assert await plugin.db.get_satiety("group") == 70
    assert await plugin.db.get_satiety("other") == 78
    await plugin.db.apply_satiety_decay_batch()
    rows = await plugin.db.execute("SELECT group_id, satiety FROM feed_groups ORDER BY group_id")
    assert rows == [("group", 70), ("other", 78)]

    timestamp += 3600
    await _seed_user_and_item(plugin, inventory=1, satiety_bonus=5)
    assert (await plugin.webui_group("group"))["satiety"] == 60
    result = await plugin.handle_feed(user_id="user", group_id="group", matched_groups={"item_request": "面包"})
    assert result == (True, "投喂面包 x1", True)
    assert await plugin.db.get_satiety("group") == 65
    assert await plugin.db.get_satiety("other") == 76


@pytest.mark.asyncio
async def test_decay_rate_changes_do_not_recalculate_past_hours(
    plugin: PluginHarness, monkeypatch: pytest.MonkeyPatch
) -> None:
    timestamp = 10_000.0
    monkeypatch.setattr(db_module, "time", SimpleNamespace(time=lambda: timestamp))
    plugin.config.bot_attr.satiety_decay_rate = 2
    await plugin.db.set_satiety(80, "group")
    await plugin.db.set_satiety(80, "other")

    timestamp += 3600
    assert "message" in await plugin.webui_save_group_rules("group", {"satiety_decay_rate": 0, "initial_satiety": 5})
    assert await plugin.db.get_satiety("group") == 78
    timestamp += 3600
    assert await plugin.db.get_satiety("group") == 78
    assert "message" in await plugin.webui_save_group_rules("group", {})
    assert await plugin.db.get_satiety("group") == 78

    timestamp += 3600
    updated = plugin.config.model_copy(deep=True)
    updated.bot_attr.satiety_decay_rate = 4
    await plugin.db.reload_config(updated)
    timestamp += 3600
    assert await plugin.db.get_satiety("group") == 72
    assert await plugin.db.get_satiety("other") == 70


@pytest.mark.parametrize(
    ("period", "hour", "expected"),
    [
        ("23:00-08:00", 22, False), ("23:00-08:00", 23, True),
        ("23:00-08:00", 0, True), ("23:00-08:00", 7, True), ("23:00-08:00", 8, False),
        ("6:00 - 12:00", 6, True), ("6:00 - 12:00", 12, False),
        ("08:00-08:00", 8, False), ("", 0, False),
    ],
)
def test_group_quiet_hours_include_start_exclude_end(period: str, hour: int, expected: bool) -> None:
    assert group_rules_module.in_quiet_hours(period, datetime(2026, 12, 4, hour)) is expected


def test_equal_quiet_hours_are_not_configured() -> None:
    assert group_rules_module.quiet_hours_status("8:00-08:00") == (False, False)


@pytest.mark.parametrize("suspended", [False, True], ids=["quiet-hours", "authorization-suspended"])
@pytest.mark.asyncio
async def test_all_registered_group_commands_are_silent_before_execution(
    plugin: PluginHarness, monkeypatch: pytest.MonkeyPatch, suspended: bool
) -> None:
    now = datetime(2026, 12, 4, 1)
    monkeypatch.setattr(group_rules_module, "datetime", SimpleNamespace(now=lambda: now))
    plugin.config.bot_attr.quiet_hours = "" if suspended else "23:00-08:00"
    assert "message" in await plugin.webui_grant("group", "manager")
    assert "message" in await plugin.webui_grant("other", "other-manager")
    if suspended:
        assert "message" in await plugin.webui_group_authorization("group", True)
    else:
        assert "message" in await plugin.webui_save_group_rules("group", {"mute_commands": True})
    await _seed_user_and_item(plugin, inventory=2)
    tables = ("users", "user_inventory", "feed_records", "feed_groups", "shop_items", "plugin_settings", "feed_group_rules")
    before = [await plugin.db.execute(f"SELECT * FROM {table}") for table in tables]

    commands = [
        component for component in collect_components(plugin)
        if component["type"] == ComponentType.COMMAND.value
    ]
    assert len(commands) == 23
    for command in commands:
        handler = getattr(plugin, command["metadata"]["handler_name"])
        assert await handler(
            "stream", "manager", "group",
            matched_groups={"item_request": "面包", "value": "15", "group_id": "group", "target_user": "new-admin"},
        ) == (True, None, True), command["name"]

    assert plugin.ctx.send.messages == []
    assert [await plugin.db.execute(f"SELECT * FROM {table}") for table in tables] == before
    assert (await plugin.webui_group("group"))["group_rules"]["quiet_now"] is not suspended
    assert plugin._is_group_enabled("other")
    assert await plugin.handle_sign_in(user_id="user", group_id="other") == (True, "签到获得10积分", True)
    assert await plugin.handle_sign_in(user_id="user") == (True, "签到获得10积分", True)
    if suspended:
        assert "message" in await plugin.webui_group_authorization("group", False)
    else:
        now = now.replace(hour=8)
    assert await plugin.handle_sign_in(user_id="user", group_id="group") == (True, "签到获得10积分", True)


@pytest.mark.asyncio
async def test_global_mute_is_inherited_unless_overridden(plugin: PluginHarness, monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 4, 1)
    monkeypatch.setattr(group_rules_module, "datetime", SimpleNamespace(now=lambda: now))
    plugin.config.bot_attr.quiet_hours = "23:00-08:00"
    plugin.config.bot_attr.mute_commands = True

    assert "message" in await plugin.webui_save_group_rules("group", {"mute_commands": False})
    assert "message" in await plugin.webui_save_group_rules("custom", {"quiet_hours": "09:00-10:00"})
    plugin.db.close()
    plugin.db.open()

    assert await plugin.handle_feed_rules(user_id="user", group_id="other") == (True, None, True)
    assert await plugin.handle_feed_rules(user_id="user", group_id="group") == (True, "投喂规则", True)
    assert await plugin.handle_feed_rules(user_id="user", group_id="custom") == (True, "投喂规则", True)
    assert await plugin.handle_feed_rules(user_id="user") == (True, "投喂规则", True)
    settings = (await plugin.webui_group("group"))["group_rules"]
    assert settings["defaults"]["mute_commands"] is True
    assert settings["overrides"]["mute_commands"] is False
    assert settings["effective"]["mute_commands"] is False

    assert "message" in await plugin.webui_save_group_rules("group", {})
    assert await plugin.handle_feed_rules(user_id="user", group_id="group") == (True, None, True)
    now = now.replace(hour=9, minute=30)
    assert await plugin.handle_feed_rules(user_id="user", group_id="group") == (True, "投喂规则", True)
    assert await plugin.handle_feed_rules(user_id="user", group_id="custom") == (True, None, True)

    plugin.config.bot_attr.mute_commands = False
    assert "message" in await plugin.webui_save_group_rules("custom", {"quiet_hours": "09:00-10:00", "mute_commands": True})
    assert await plugin.handle_feed_rules(user_id="user", group_id="custom") == (True, None, True)


@pytest.mark.parametrize("legacy_mute", [True, False])
@pytest.mark.asyncio
async def test_group_rules_migration_preserves_cap_and_mute(plugin: PluginHarness, legacy_mute: bool) -> None:
    await plugin.db.execute_commit("DROP TABLE feed_group_rules")
    mute_definition = "NOT NULL DEFAULT 0" if legacy_mute else ""
    await plugin.db.execute_commit(
        f"""
        CREATE TABLE feed_group_rules (
            group_id TEXT PRIMARY KEY,
            base_points INTEGER,
            consecutive_bonus INTEGER,
            max_consecutive_bonus INTEGER,
            initial_satiety REAL,
            satiety_decay_rate REAL,
            seek_feed_threshold REAL,
            seek_feed_cooldown REAL,
            quiet_hours TEXT,
            mute_commands INTEGER {mute_definition} CHECK (mute_commands IN (0, 1))
        )
        """
    )
    await plugin.db.execute_commit(
        """
        INSERT INTO feed_group_rules (group_id, base_points, max_consecutive_bonus, quiet_hours, mute_commands)
        VALUES ('active', 3, 42, '23:00-07:00', 1), ('default', 0, 0, '', 0)
        """
    )
    plugin.db.close()
    plugin.db.open()

    active = await plugin.db.get_group_rules("active")
    assert active.max_sign_points == 42
    assert (active.base_points, active.quiet_hours, active.mute_commands) == (3, "23:00-07:00", True)
    inherited = await plugin.db.get_group_rules("default")
    assert (inherited.base_points, inherited.max_sign_points, inherited.quiet_hours) == (0, 0, "")
    assert inherited.mute_commands is (None if legacy_mute else False)


def _qq_group_command(client_type: str | None = "snowluma") -> dict[str, Any]:
    metadata = {"napcat_message_type": "group"}
    if client_type is not None:
        metadata["client_type"] = client_type
    return {
        "stream_id": "qq-stream", "group_id": "10001", "user_id": "20002", "platform": "qq",
        "message": {
            "platform": "qq",
            "message_info": {
                "group_info": {"group_id": "10001"},
                "user_info": {"user_id": "20002"},
                "additional_config": metadata,
            },
        },
    }


@pytest.mark.parametrize(
    ("role", "client_type", "adapter"),
    [
        ("owner", None, "napcat-adapter"),
        ("admin", "snowluma", "snowluma-adapter"),
        ("admin", "napcat", "snowluma-adapter"),
        ("owner", "onebot_v11", "snowluma-adapter"),
    ],
)
@pytest.mark.asyncio
async def test_qq_group_managers_can_operate_only_with_current_role(
    plugin: PluginHarness, role: str, client_type: str | None, adapter: str
) -> None:
    command = _qq_group_command(client_type)
    plugin.config.bot_attr.satiety_decay_rate = 0
    plugin.ctx.api.member = {"group_id": 10001, "user_id": 20002, "role": role}
    assert "message" in await plugin.webui_grant("10001", "manual-admin")
    assert "message" in await plugin.webui_qq_admin_management("10001", "allow")

    assert (await plugin.handle_admin_group_add_item(**command, matched_groups={"name": "面包", "price": "5"}))[0]
    assert (await plugin.handle_admin_modify_satiety(
        **command, matched_groups={"scope": "群", "item_name": "面包", "satiety": "12"}
    ))[0]
    assert (await plugin.webui_shop("10001"))["rows"][0]["bonus"] == 12
    assert (await plugin.handle_admin_attr(**command, matched_groups={"attr_key": "satiety", "attr_value": "65"}))[0]
    assert await plugin.db.get_satiety("10001") == 65
    assert (await plugin.handle_admin_points(**command, matched_groups={"target_user": "30003", "amount": "7"}))[0]
    assert (await plugin.handle_sign_in(user_id="30003", group_id="10001"))[0]
    assert (await plugin.handle_admin_reset_sign(**command, matched_groups={"target_user": "30003"}))[0]
    member = (await plugin.webui_member("30003", "10001"))["member"]
    assert (member["points"], member["signs"]) == (17, 0)
    assert (await plugin.handle_admin_group_remove_item(**command, matched_groups={"item_name": "面包"}))[0]
    assert (await plugin.webui_shop("10001"))["rows"] == []
    assert await plugin.db.get_group_admins("10001") == ["manual-admin"]

    plugin.ctx.api.member["role"] = "member"
    assert await plugin.handle_admin_group_add_item(**command, matched_groups={"name": "曲奇", "price": "5"}) == (
        False, "非管理员", True
    )
    assert plugin.ctx.api.calls == [(
        f"maibot-team.{adapter}.adapter.napcat.group.get_group_member_info",
        {"version": "1", "group_id": "10001", "user_id": "20002", "no_cache": True},
    )] * 7


@pytest.mark.parametrize(
    "member",
    [
        {"group_id": 10002, "user_id": 20002, "role": "owner"},
        {"group_id": 10001, "user_id": 20003, "role": "owner"},
        {"group_id": 10001, "user_id": 20002, "role": "unknown"},
        {"success": False, "group_id": 10001, "user_id": 20002, "role": "owner"},
        None,
        RuntimeError("adapter offline"),
    ],
)
@pytest.mark.asyncio
async def test_qq_group_manager_requires_verified_member(plugin: PluginHarness, member: Any) -> None:
    await plugin.webui_grant("10001", "manual-admin")
    await plugin.webui_qq_admin_management("10001", "allow")
    plugin.ctx.api.member = member

    assert await plugin.handle_admin_group_add_item(
        **_qq_group_command(), matched_groups={"name": "面包", "price": "5"},
    ) == (False, "非管理员", True)
    assert (await plugin.webui_shop("10001"))["rows"] == []


@pytest.mark.parametrize("source", ["relayed", "private", "non_qq", "wrong_actor", "unsupported_adapter"])
@pytest.mark.asyncio
async def test_qq_group_manager_is_not_resolved_from_other_sources(plugin: PluginHarness, source: str) -> None:
    await plugin.webui_grant("10001", "manual-admin")
    await plugin.webui_qq_admin_management("10001", "allow")
    command = _qq_group_command()
    message = command["message"]
    info = message["message_info"]
    metadata = info["additional_config"]
    if source == "relayed":
        metadata["relayed_by_plugin"] = "relay"
    elif source == "private":
        metadata["napcat_message_type"] = "private"
    elif source == "non_qq":
        command["platform"] = message["platform"] = "other"
    elif source == "wrong_actor":
        info["user_info"]["user_id"] = "20003"
    else:
        metadata["client_type"] = "unknown"

    result = await plugin.handle_admin_group_add_item(**command, matched_groups={"name": "面包", "price": "5"})
    assert result == (False, "非管理员", True)
    assert plugin.ctx.api.calls == []


@pytest.mark.parametrize("manual_admin", [True, False])
@pytest.mark.asyncio
async def test_group_feed_management_does_not_grant_global_or_cross_group_control(
    plugin: PluginHarness, manual_admin: bool
) -> None:
    await plugin.webui_grant("10001", "20002" if manual_admin else "manual-admin")
    await plugin.webui_qq_admin_management("10001", "allow")
    await plugin.webui_add_item("面包", 5, 7)
    plugin.ctx.api.member = {"group_id": 10001, "user_id": 20002, "role": "owner"}
    command = _qq_group_command()
    forbidden = (False, "非管理员", True)
    assert await plugin.handle_admin_modify_satiety(
        **command, matched_groups={"scope": "全局", "item_name": "面包", "satiety": "12"},
    ) == forbidden
    assert (await plugin.webui_shop())["rows"][0]["bonus"] == 7
    for handler, arguments in (
        (plugin.handle_admin_points, {"target_user": "30003", "amount": "7"}),
        (plugin.handle_admin_attr, {"attr_key": "satiety", "attr_value": "65"}),
        (plugin.handle_admin_reset_sign, {"target_user": "30003"}),
    ):
        assert await handler(**command, matched_groups={"target_group": "10002", **arguments}) == forbidden
    assert await plugin.db.get_group_admins("10002") == []
    assert (await plugin.webui_member("30003", "10002"))["member"] is None
    if not manual_admin:
        authorization = {"group_id": "10001", "target_user": "manual-admin"}
        assert await plugin.handle_admin_grant(**command, matched_groups=authorization) == forbidden
        assert await plugin.handle_admin_revoke(**command, matched_groups=authorization) == forbidden
        assert await plugin.handle_admin_list_groups(**command) == forbidden
        assert await plugin.handle_admin_points(
            user_id="20002", platform="qq", matched_groups={"target_group": "10001", "target_user": "30003", "amount": "7"},
        ) == forbidden
    assert plugin.ctx.api.calls == []


@pytest.mark.asyncio
async def test_qq_group_management_setting_is_opt_in_and_persists(plugin: PluginHarness) -> None:
    command = _qq_group_command()
    arguments = {"name": "面包", "price": "5"}
    plugin.ctx.api.member = {"group_id": 10001, "user_id": 20002, "role": "owner"}
    assert "error" in await plugin.webui_qq_admin_management("10001", "allow")
    assert await plugin.db.list_groups() == []
    assert "message" in await plugin.webui_grant("10001", "manual-admin")
    assert not await plugin.db.qq_admin_management_enabled("10001")
    assert await plugin.handle_admin_group_add_item(**command, matched_groups=arguments) == (False, "非管理员", True)
    assert plugin.ctx.api.calls == []

    assert "message" in await plugin.webui_qq_admin_management("10001", "allow")
    plugin.db.close()
    plugin.db.open()
    info = await plugin.webui_info()
    authorized = next(group for group in info["groups"] if group["id"] == "10001")
    assert authorized["qq_admin_management"] is True
    assert authorized["qq_admin_management_override"] is True

    assert "message" in await plugin.webui_qq_admin_management("10001", "deny")
    assert await plugin.handle_admin_group_add_item(**command, matched_groups=arguments) == (False, "非管理员", True)
    assert (await plugin.handle_admin_group_add_item(user_id="manual-admin", group_id="10001", matched_groups=arguments))[0]
    assert plugin.ctx.api.calls == []


@pytest.mark.asyncio
async def test_qq_group_management_default_only_applies_to_active_inheriting_groups(plugin: PluginHarness) -> None:
    group_id = "10001"
    command = _qq_group_command()
    plugin.ctx.api.member = {"group_id": 10001, "user_id": 20002, "role": "owner"}
    group_points = {"target_user": "30003", "amount": "7"}
    forbidden = (False, "非管理员", True)
    updated = plugin.config.model_copy(deep=True)
    updated.filter.qq_admin_management = True
    await plugin.db.reload_config(updated)
    await plugin.db.set_satiety(50, group_id)

    assert await plugin.handle_admin_points(**command, matched_groups=group_points) == forbidden
    assert plugin.ctx.api.calls == []
    assert "message" in await plugin.webui_grant(group_id, "manual-admin")
    assert (await plugin.handle_admin_points(**command, matched_groups=group_points))[0]
    info = await plugin.webui_info()
    assert info["qq_admin_management_default"] is True
    authorized = next(group for group in info["groups"] if group["id"] == group_id)
    assert authorized["qq_admin_management"] is True
    assert authorized["qq_admin_management_override"] is None

    assert "error" in await plugin.webui_qq_admin_management(group_id, "invalid")
    assert "message" in await plugin.webui_qq_admin_management(group_id, "deny")
    plugin.db.close()
    plugin.db.open()
    assert await plugin.handle_admin_points(**command, matched_groups=group_points) == forbidden
    assert len(plugin.ctx.api.calls) == 1

    assert "message" in await plugin.webui_qq_admin_management(group_id, "inherit")
    assert "message" in await plugin.webui_group_authorization(group_id, True)
    assert not await plugin.db.qq_admin_management_enabled(group_id)
    assert await plugin.handle_admin_points(**command, matched_groups=group_points) == (True, None, True)
    assert len(plugin.ctx.api.calls) == 1
    assert "message" in await plugin.webui_group_authorization(group_id, False)
    assert (await plugin.handle_admin_points(**command, matched_groups=group_points))[0]

    await plugin.db.reload_config(plugin.config)
    assert await plugin.handle_admin_points(**command, matched_groups=group_points) == forbidden
    assert len(plugin.ctx.api.calls) == 2


@pytest.mark.asyncio
async def test_legacy_qq_group_management_preserves_opt_ins(plugin: PluginHarness) -> None:
    for group_id in ("10001", "10002"):
        assert "message" in await plugin.webui_grant(group_id, "manual-admin")
    await plugin.db.execute_commit("ALTER TABLE feed_groups ADD COLUMN qq_admin_management INTEGER NOT NULL DEFAULT 0")
    await plugin.db.execute_commit("UPDATE feed_groups SET qq_admin_management = 1 WHERE group_id = '10001'")
    await plugin.db.execute_commit("ALTER TABLE feed_groups DROP COLUMN qq_admin_management_override")
    plugin.db.close()
    plugin.db.open()

    assert await plugin.db.list_groups() == [
        ("10001", True, False, ["manual-admin"], True),
        ("10002", True, False, ["manual-admin"], None),
    ]
    assert await plugin.db.qq_admin_management_enabled("10001")
    assert not await plugin.db.qq_admin_management_enabled("10002")

    assert "message" in await plugin.webui_qq_admin_management("10001", "deny")
    plugin.db.close()
    plugin.db.open()
    assert not await plugin.db.qq_admin_management_enabled("10001")
