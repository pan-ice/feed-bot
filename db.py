"""投喂插件 — 异步数据库层。"""

from __future__ import annotations

from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, List, Tuple

import asyncio
import json
import logging
import os
import re
import sqlite3
import threading
import time

from .config import FeedBotConfig, LEGACY_SIGN_CAP_KEY, MAX_SIGN_BASE_POINTS, SignConfig
from .group_rules import GroupRuleOverrides, in_quiet_hours

DB_FILENAME = "feed_bot.db"
LEGACY_DB_PATH = Path(__file__).absolute().parent / "data" / DB_FILENAME
_PLUGIN_ID = "github.pan-ice.plugins-feed-bot"
_WEBUI_BACKUP_NAME = re.compile(rf"{re.escape(_PLUGIN_ID)}\.[0-9]{{20}}")
_LEGACY_DATA_TABLES = frozenset({"users", "shop_items", "user_inventory", "feed_records", "feed_groups"})
_MIGRATION_LOCK_TIMEOUT_SECONDS = 15.0
_MIGRATION_RETRY_SECONDS = 0.05
_GROUP_ENABLED_MIGRATION_KEY = "group_enabled_authorization_v1"
_GROUP_RULE_FIELDS = tuple(GroupRuleOverrides.model_fields)
_GROUP_RULE_COLUMNS = ", ".join(_GROUP_RULE_FIELDS)
_GROUP_RULE_PLACEHOLDERS = ", ".join(f":{name}" for name in _GROUP_RULE_FIELDS)
_GROUP_RULE_UPDATES = ", ".join(f"{name} = excluded.{name}" for name in _GROUP_RULE_FIELDS)
_SATIETY_AFTER_DECAY = """
    CASE WHEN last_decay_time <= 0 THEN satiety ELSE MAX(0.0, satiety -
        MAX(0.0, :now - last_decay_time) / 3600.0 * COALESCE(
            (SELECT satiety_decay_rate FROM feed_group_rules WHERE group_id = feed_groups.group_id),
            :default_rate
        )
    ) END
"""


def _legacy_database_exists(path: Path) -> bool:
    try:
        path.lstat()
    except FileNotFoundError:
        if path.with_name(f"{path.name}-wal").exists():
            raise sqlite3.DatabaseError(f"旧库主文件缺失，但仍有 SQLite WAL 文件：{path}") from None
        return False
    return True


def _find_legacy_database(legacy_path: Path) -> Path | None:
    """优先使用安装目录里的旧库，否则检查本插件最近一次 WebUI 重装备份。"""
    if _legacy_database_exists(legacy_path):
        return legacy_path
    if not legacy_path.is_absolute() or legacy_path.parent.name != "data" or legacy_path.name != DB_FILENAME:
        return None

    backups_dir = legacy_path.parent.parent.parent / ".update_backups"
    if backups_dir.is_symlink() or backups_dir.is_junction():
        raise sqlite3.DatabaseError(f"WebUI 更新备份目录不能是链接：{backups_dir}")
    try:
        latest = max(
            (entry for entry in backups_dir.iterdir() if _WEBUI_BACKUP_NAME.fullmatch(entry.name)),
            key=lambda entry: entry.name,
            default=None,
        )
    except FileNotFoundError:
        return None
    if latest is None:
        return None

    data_dir = latest / "data"
    manifest_path = latest / "_manifest.json"
    archived_db = data_dir / DB_FILENAME
    for path in (
        latest,
        data_dir,
        manifest_path,
        archived_db,
        archived_db.with_name(f"{DB_FILENAME}-wal"),
        archived_db.with_name(f"{DB_FILENAME}-shm"),
    ):
        if path.is_symlink() or path.is_junction():
            raise sqlite3.DatabaseError(f"WebUI 更新备份不能包含链接：{path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(manifest, dict) or manifest.get("id") != _PLUGIN_ID:
        raise sqlite3.DatabaseError(f"WebUI 更新备份不属于投喂插件：{latest}")
    return archived_db if _legacy_database_exists(archived_db) else None


def _write_legacy_snapshot(source_path: Path, backup_path: Path) -> None:
    lock_deadline = time.monotonic() + _MIGRATION_LOCK_TIMEOUT_SECONDS

    def check_progress(status: int, _remaining: int, _total: int) -> None:
        nonlocal lock_deadline
        if status == sqlite3.SQLITE_OK:
            lock_deadline = time.monotonic() + _MIGRATION_LOCK_TIMEOUT_SECONDS
        elif status in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED) and time.monotonic() >= lock_deadline:
            raise sqlite3.OperationalError(f"旧库锁定，备份超时：{source_path}")

    source_uri = f"{source_path.absolute().as_uri()}?mode=ro"
    with (
        closing(sqlite3.connect(source_uri, uri=True, timeout=_MIGRATION_RETRY_SECONDS)) as source,
        closing(sqlite3.connect(backup_path)) as backup,
    ):
        source.backup(backup, pages=128, progress=check_progress, sleep=_MIGRATION_RETRY_SECONDS)
        if backup.execute("PRAGMA journal_mode=DELETE").fetchone() != ("delete",):
            raise sqlite3.DatabaseError(f"投喂数据库备份未能生成独立的 SQLite 文件：{source_path}")
        if backup.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
            raise sqlite3.DatabaseError(f"投喂数据库备份未通过完整性检查：{source_path}")
        tables = {row[0] for row in backup.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        missing_tables = _LEGACY_DATA_TABLES - tables
        if missing_tables:
            raise sqlite3.DatabaseError(f"旧库缺少投喂数据表：{', '.join(sorted(missing_tables))}（{source_path}）")


def _publish_legacy_snapshot(source_path: Path, target_path: Path) -> bool:
    """发布经过校验的旧库快照，不覆盖已有数据库。"""
    with TemporaryDirectory(prefix=".feed-db-migration-", dir=target_path.parent) as staging_dir:
        backup_path = Path(staging_dir) / target_path.name
        _write_legacy_snapshot(source_path, backup_path)
        try:
            if os.name == "nt":
                backup_path.rename(target_path)
            else:
                os.link(backup_path, target_path)
        except FileExistsError:
            return False
    return True


class _Rollback(Exception):
    """用于在 run_in_transaction 中安全回滚事务的信号异常。

    抛出此异常时，事务会 ROLLBACK（不 COMMIT），run_in_transaction 返回 None。
    适用于「事务内检测到不需要执行」的场景（如饱食度已满），
    而非真正的错误——调用方通过检查返回值 None 来区分。
    """


class AsyncDatabase:
    """线程安全的异步 SQLite 数据库封装。"""

    def __init__(self, path: Path, config: FeedBotConfig) -> None:
        self._path = path
        self.config = config
        self._db: sqlite3.Connection | None = None
        self._lock = threading.Lock()

    # ---- 连接管理 ----

    def open(self, *, legacy_path: Path | None = None) -> Path | None:
        """打开数据库并初始化表结构，迁移旧库时返回其来源路径。"""
        with self._lock:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            migrated_from = None
            if legacy_path is not None and not (self._path.exists() or self._path.is_symlink()):
                source_path = None
                try:
                    source_path = _find_legacy_database(legacy_path)
                    if source_path is not None and _publish_legacy_snapshot(source_path, self._path):
                        migrated_from = source_path
                except (OSError, ValueError, sqlite3.Error) as error:
                    raise RuntimeError(
                        f"投喂数据库迁移失败：{source_path or legacy_path} → {self._path}（{error}）"
                    ) from error

            # isolation_level=None 关闭 Python 自动事务管理，由代码手动控制 BEGIN/COMMIT/ROLLBACK
            # 避免手动 BEGIN 与 Python 隐式事务冲突导致 OperationalError
            self._db = connection = sqlite3.connect(self._path, check_same_thread=False, isolation_level=None)
            try:
                connection.execute("PRAGMA journal_mode=WAL")
                with connection:
                    connection.execute("BEGIN")
                    self._init_tables()
            except Exception:
                connection.close()
                self._db = None
                raise
            # 迁移单独一个事务，失败不影响建表
            try:
                self._migrate_per_group_data()
            except Exception as error:
                # 迁移失败不应阻塞加载，记录错误后继续
                logging.getLogger(__name__).error(f"数据迁移失败: {error}")
            return migrated_from

    def close(self) -> None:
        """关闭数据库连接（同步，由 asyncio.to_thread 调用）。"""
        with self._lock:
            if self._db is not None:
                self._db.close()
                self._db = None

    @property
    def is_open(self) -> bool:
        return self._db is not None

    # ---- 异步查询方法 ----

    async def execute(
        self, sql: str, params: tuple[Any, ...] | list[Any] = ()
    ) -> list[tuple[Any, ...]]:
        """线程安全地执行 SQL 并返回 fetchall 结果。"""

        def _do() -> list[tuple[Any, ...]]:
            with self._lock:
                if self._db is None:
                    raise RuntimeError("数据库未初始化")
                cursor = self._db.execute(sql, params)
                return cursor.fetchall()

        return await asyncio.to_thread(_do)

    async def fetchone(
        self, sql: str, params: tuple[Any, ...] | list[Any] = ()
    ) -> tuple[Any, ...] | None:
        """线程安全地执行 SQL 并返回 fetchone 结果。"""

        def _do() -> tuple[Any, ...] | None:
            with self._lock:
                if self._db is None:
                    raise RuntimeError("数据库未初始化")
                cursor = self._db.execute(sql, params)
                return cursor.fetchone()

        return await asyncio.to_thread(_do)

    async def execute_commit(
        self, sql: str, params: tuple[Any, ...] | list[Any] = ()
    ) -> None:
        """线程安全地执行 SQL 并提交（单语句事务）。"""

        def _do() -> None:
            with self._lock:
                if self._db is None:
                    raise RuntimeError("数据库未初始化")
                self._db.execute("BEGIN")
                self._db.execute(sql, params)
                self._db.execute("COMMIT")

        await asyncio.to_thread(_do)

    async def execute_rowcount(
        self, sql: str, params: tuple[Any, ...] | list[Any] = ()
    ) -> int:
        """线程安全地执行 UPDATE/DELETE 并返回影响行数（单语句事务）。"""

        def _do() -> int:
            with self._lock:
                if self._db is None:
                    raise RuntimeError("数据库未初始化")
                self._db.execute("BEGIN")
                cursor = self._db.execute(sql, params)
                self._db.execute("COMMIT")
                return cursor.rowcount

        return await asyncio.to_thread(_do)

    async def commit(self) -> None:
        """线程安全地提交事务。"""

        def _do() -> None:
            with self._lock:
                if self._db is None:
                    raise RuntimeError("数据库未初始化")
                self._db.execute("COMMIT")

        await asyncio.to_thread(_do)

    async def execute_many(
        self, sql: str, params_seq: list[tuple[Any, ...]]
    ) -> None:
        """线程安全地执行多条 SQL 并提交（多语句事务）。"""

        def _do() -> None:
            with self._lock:
                if self._db is None:
                    raise RuntimeError("数据库未初始化")
                self._db.execute("BEGIN")
                for params in params_seq:
                    self._db.execute(sql, params)
                self._db.execute("COMMIT")

        await asyncio.to_thread(_do)

    async def run_in_transaction(
        self, func: Any, *args: Any, **kwargs: Any
    ) -> Any:
        """在单个事务中执行同步函数 func(db_cursor, *args, **kwargs)。

        func 接收 sqlite3.Cursor 作为第一个参数，内部执行多条 SQL，
       成功自动 COMMIT，异常自动 ROLLBACK。
       抛出 _Rollback 时回滚并返回 None（不视为错误）。
        """
        def _do() -> Any:
            with self._lock:
                if self._db is None:
                    raise RuntimeError("数据库未初始化")
                try:
                    self._db.execute("BEGIN")
                    cursor = self._db.cursor()
                    result = func(cursor, *args, **kwargs)
                    self._db.execute("COMMIT")
                    return result
                except _Rollback:
                    try:
                        self._db.execute("ROLLBACK")
                    except Exception:
                        pass
                    return None
                except Exception:
                    try:
                        self._db.execute("ROLLBACK")
                    except Exception:
                        pass
                    raise

        return await asyncio.to_thread(_do)

    # ---- 数据库初始化（同步，仅在 open() 中调用） ----

    def _init_tables(self) -> None:
        """创建所有数据库表。"""
        assert self._db is not None

        self._db.execute(
            """
            CREATE TABLE IF NOT EXISTS users (
                user_id TEXT PRIMARY KEY,
                nickname TEXT NOT NULL DEFAULT '',
                points INTEGER NOT NULL DEFAULT 0,
                total_sign_days INTEGER NOT NULL DEFAULT 0,
                consecutive_sign_days INTEGER NOT NULL DEFAULT 0,
                last_sign_time REAL NOT NULL DEFAULT 0,
                total_feed_count INTEGER NOT NULL DEFAULT 0,
                created_at REAL NOT NULL
            )
            """
        )
        self._db.execute(
            """
            CREATE TABLE IF NOT EXISTS plugin_settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
            """
        )
        self._db.execute(
            """
            CREATE TABLE IF NOT EXISTS shop_items (
                item_id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                emoji TEXT NOT NULL DEFAULT '',
                description TEXT NOT NULL DEFAULT '',
                price INTEGER NOT NULL,
                feed_reply_hint TEXT NOT NULL DEFAULT '',
                category TEXT NOT NULL DEFAULT '',
                satiety_bonus REAL NOT NULL DEFAULT 5.0,
                scope TEXT NOT NULL DEFAULT 'global',
                group_id TEXT NOT NULL DEFAULT '',
                is_on_sale INTEGER NOT NULL DEFAULT 1,
                created_by TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL
            )
            """
        )
        self._db.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_shop_items_scope
            ON shop_items(scope, group_id)
            """
        )
        self._db.execute(
            """
            CREATE TABLE IF NOT EXISTS user_inventory (
                user_id TEXT NOT NULL,
                item_id INTEGER NOT NULL,
                quantity INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (user_id, item_id)
            )
            """
        )
        self._db.execute(
            """
            CREATE TABLE IF NOT EXISTS feed_records (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id TEXT NOT NULL,
                nickname TEXT NOT NULL DEFAULT '',
                group_id TEXT NOT NULL DEFAULT '',
                item_id INTEGER NOT NULL,
                item_name TEXT NOT NULL,
                item_emoji TEXT NOT NULL DEFAULT '',
                quantity INTEGER NOT NULL DEFAULT 1,
                reply_text TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL
            )
            """
        )
        self._db.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_feed_records_user
            ON feed_records(user_id)
            """
        )
        self._db.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_feed_records_time
            ON feed_records(created_at)
            """
        )
        self._db.execute(
            """
            CREATE TABLE IF NOT EXISTS feed_groups (
                group_id TEXT PRIMARY KEY,
                enabled INTEGER NOT NULL DEFAULT 1,
                satiety REAL NOT NULL DEFAULT -1,
                last_seek_feed_time REAL NOT NULL DEFAULT 0,
                created_at REAL NOT NULL
            )
            """
        )
        self._init_group_rules_table()

        # 迁移：添加投喂数量列（批量投喂记录）
        feed_record_columns = {
            row[1] for row in self._db.execute("PRAGMA table_info(feed_records)").fetchall()
        }
        if "quantity" not in feed_record_columns:
            self._db.execute(
                "ALTER TABLE feed_records ADD COLUMN quantity INTEGER NOT NULL DEFAULT 1"
            )

        # 迁移：添加 last_decay_time 列（基于时间戳衰减）
        try:
            self._db.execute(
                "ALTER TABLE feed_groups ADD COLUMN last_decay_time REAL NOT NULL DEFAULT 0"
            )
            # 将现有记录的 last_decay_time 设为当前时间，避免首次加载大量衰减
            self._db.execute(
                "UPDATE feed_groups SET last_decay_time = ? WHERE last_decay_time = 0 AND satiety >= 0",
                (time.time(),),
            )
        except sqlite3.OperationalError:
            pass  # 列已存在

        # 迁移：添加 group_admin_users 列（群管理员持久化，替代 config.toml 写入）
        feed_group_columns = {
            row[1] for row in self._db.execute("PRAGMA table_info(feed_groups)").fetchall()
        }
        if "group_admin_users" not in feed_group_columns:
            self._db.execute(
                "ALTER TABLE feed_groups ADD COLUMN group_admin_users TEXT NOT NULL DEFAULT ''"
            )
            # 从旧版本直接升级时，在同一事务中补齐已有群的初始管理员。
            for item in self.config.filter.group_admins:
                gid = item.gid()
                admins = item.admin_list()
                if not gid or not admins:
                    continue
                self._db.execute(
                    "UPDATE feed_groups SET group_admin_users = ? WHERE group_id = ?",
                    (self._serialize_admin_list(admins), gid),
                )

        if "qq_admin_management_override" not in feed_group_columns:
            self._db.execute(
                """
                ALTER TABLE feed_groups ADD COLUMN qq_admin_management_override INTEGER
                CHECK (qq_admin_management_override IN (0, 1))
                """
            )
            if "qq_admin_management" in feed_group_columns:
                self._db.execute(
                    "UPDATE feed_groups SET qq_admin_management_override = 1 WHERE qq_admin_management = 1"
                )

        if "authorization_suspended" not in feed_group_columns:
            self._db.execute(
                """
                ALTER TABLE feed_groups ADD COLUMN authorization_suspended INTEGER NOT NULL DEFAULT 0
                CHECK (authorization_suspended IN (0, 1))
                """
            )

        self._migrate_group_enabled_authorization()

    def _init_group_rules_table(self) -> None:
        """迁移旧的上限字段和静默模式，保留已有群的规则。"""
        assert self._db is not None
        columns = {column[1]: column for column in self._db.execute("PRAGMA table_info(feed_group_rules)")}
        legacy_fields = {}
        if LEGACY_SIGN_CAP_KEY in columns:
            legacy_fields["max_sign_points"] = LEGACY_SIGN_CAP_KEY
        if "mute_commands" in columns and columns["mute_commands"][3] == 1:
            legacy_fields["mute_commands"] = "NULLIF(mute_commands, 0)"
        if legacy_fields:
            self._db.execute("ALTER TABLE feed_group_rules RENAME TO feed_group_rules_legacy")

        self._db.execute(
            """
            CREATE TABLE IF NOT EXISTS feed_group_rules (
                group_id TEXT PRIMARY KEY,
                base_points INTEGER,
                consecutive_bonus INTEGER,
                max_sign_points INTEGER,
                initial_satiety REAL,
                satiety_decay_rate REAL,
                seek_feed_threshold REAL,
                seek_feed_cooldown REAL,
                quiet_hours TEXT,
                mute_commands INTEGER CHECK (mute_commands IN (0, 1))
            )
            """
        )
        if legacy_fields:
            copied_columns = ", ".join(legacy_fields.get(field, field) for field in _GROUP_RULE_FIELDS)
            self._db.execute(
                f"""
                INSERT INTO feed_group_rules (group_id, {_GROUP_RULE_COLUMNS})
                SELECT group_id, {copied_columns} FROM feed_group_rules_legacy
                """
            )
            self._db.execute("DROP TABLE feed_group_rules_legacy")

    def _migrate_group_enabled_authorization(self) -> None:
        """一次性将旧版 enabled 占位值迁移为真实群授权状态。"""
        assert self._db is not None
        migrated = self._db.execute(
            "SELECT 1 FROM plugin_settings WHERE key = ?",
            (_GROUP_ENABLED_MIGRATION_KEY,),
        ).fetchone()
        if migrated is not None:
            return

        # 旧版本的普通群数据也会写 enabled=1，不能直接视为已经授权。
        self._db.execute(
            """
            UPDATE feed_groups
            SET enabled = CASE
                WHEN TRIM(group_admin_users) != '' THEN 1
                ELSE 0
            END
            """
        )
        for item in self.config.filter.group_admins:
            gid = item.gid()
            if gid:
                config_admins = item.admin_list()
                self._db.execute(
                    """
                    UPDATE feed_groups
                    SET enabled = 1,
                        group_admin_users = CASE
                            WHEN TRIM(group_admin_users) = '' AND ? != '' THEN ?
                            ELSE group_admin_users
                        END
                    WHERE group_id = ?
                    """,
                    (
                        self._serialize_admin_list(config_admins),
                        self._serialize_admin_list(config_admins),
                        gid,
                    ),
                )

        self._db.execute(
            "INSERT INTO plugin_settings (key, value) VALUES (?, '1')",
            (_GROUP_ENABLED_MIGRATION_KEY,),
        )

    def _migrate_per_group_data(self) -> None:
        """将旧的无群号前缀的用户数据迁移为带群号前缀的格式。"""
        assert self._db is not None

        # 收集所有群号
        group_ids: set[str] = set()
        cursor = self._db.execute("SELECT group_id FROM feed_groups")
        for row in cursor.fetchall():
            if row[0]:
                group_ids.add(row[0])
        cursor = self._db.execute("SELECT DISTINCT group_id FROM feed_records WHERE group_id != ''")
        for row in cursor.fetchall():
            if row[0]:
                group_ids.add(row[0])

        if not group_ids:
            return

        try:
            self._db.execute("BEGIN")
            for gid in group_ids:
                prefix = f"{gid}:"
                # 跳过已有前缀记录的群
                cursor = self._db.execute(
                    "SELECT 1 FROM users WHERE user_id LIKE ? LIMIT 1",
                    (prefix + "%",),
                )
                if cursor.fetchone():
                    continue

                # 从 feed_records 获取该群投喂过的旧用户（纯QQ号，无冒号前缀）
                old_users: set[str] = set()
                cursor = self._db.execute(
                    "SELECT DISTINCT user_id FROM feed_records WHERE group_id = ? AND user_id NOT LIKE ?",
                    (gid, prefix + "%"),
                )
                for row in cursor.fetchall():
                    old_users.add(row[0])

                for old_uid in old_users:
                    new_uid = f"{gid}:{old_uid}"
                    # 检查新记录是否已存在
                    cursor = self._db.execute(
                        "SELECT 1 FROM users WHERE user_id = ?",
                        (new_uid,),
                    )
                    if cursor.fetchone():
                        continue

                    # 复制 users 记录（不改原记录，因为可能属于其他群）
                    cursor = self._db.execute(
                        "SELECT nickname, points, total_sign_days, consecutive_sign_days, last_sign_time, total_feed_count, created_at FROM users WHERE user_id = ?",
                        (old_uid,),
                    )
                    src = cursor.fetchone()
                    if src:
                        self._db.execute(
                            """
                            INSERT OR IGNORE INTO users (user_id, nickname, points, total_sign_days,
                                                          consecutive_sign_days, last_sign_time,
                                                          total_feed_count, created_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (new_uid, src[0], src[1], src[2], src[3], src[4], src[5], src[6]),
                        )

                    # 复制 user_inventory（只复制该群可见的道具）
                    cursor = self._db.execute(
                        "SELECT item_id, quantity FROM user_inventory WHERE user_id = ?",
                        (old_uid,),
                    )
                    for inv_row in cursor.fetchall():
                        self._db.execute(
                            """
                            INSERT OR IGNORE INTO user_inventory (user_id, item_id, quantity)
                            VALUES (?, ?, ?)
                            """,
                            (new_uid, inv_row[0], inv_row[1]),
                        )

                    # 迁移 feed_records（只迁移该群的）
                    self._db.execute(
                        "UPDATE feed_records SET user_id = ? WHERE user_id = ? AND group_id = ?",
                        (new_uid, old_uid, gid),
                    )

            self._db.execute("COMMIT")
        except Exception:
            self._db.execute("ROLLBACK")
            raise

    # ---- 数据访问方法 ----

    @staticmethod
    def user_key(user_id: str, group_id: str = "") -> str:
        """返回群隔离的用户键 '群号:QQ号'。"""
        if group_id:
            return f"{group_id}:{user_id}"
        return user_id

    async def ensure_user(self, user_id: str, nickname: str, group_id: str = "") -> None:
        """按群隔离地创建成员，更新已有成员的非空昵称。"""
        uid = self.user_key(user_id, group_id)
        await self.execute_commit(
            """
            INSERT INTO users (user_id, nickname, created_at) VALUES (?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET nickname = excluded.nickname
            WHERE excluded.nickname != '' AND users.nickname != excluded.nickname
            """,
            (uid, nickname, time.time()),
        )

    # ---- 插件设置（键值存储） ----

    async def get_setting(self, key: str) -> str | None:
        """读取插件键值设置，不存在返回 None。"""
        row = await self.fetchone(
            "SELECT value FROM plugin_settings WHERE key = ?", (key,)
        )
        return row[0] if row else None

    async def set_setting(self, key: str, value: str) -> None:
        """写入插件键值设置（存在则覆盖）。"""
        await self.execute_commit(
            """
            INSERT INTO plugin_settings (key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            (key, value),
        )

    async def get_sign_points_override(self) -> int | None:
        override = await self.get_setting("sign_base_points")
        if override is None:
            return None
        try:
            points = int(override)
        except ValueError as error:
            raise ValueError(f"数据库设置 sign_base_points 不是整数：{override!r}") from error
        if not 0 <= points <= MAX_SIGN_BASE_POINTS:
            raise ValueError(
                f"数据库设置 sign_base_points 超出允许范围：{points}，应在 0-{MAX_SIGN_BASE_POINTS} 之间"
            )
        return points

    async def resolve_sign_base_points(self, configured_points: int) -> int:
        override = await self.get_sign_points_override()
        return configured_points if override is None else override

    async def get_default_sign_config(self) -> SignConfig:
        config = self.config.sign
        return config.model_copy(update={"base_points": await self.resolve_sign_base_points(config.base_points)})

    async def get_sign_config(self, group_id: str) -> SignConfig:
        """群签到覆盖优先于全局 QQ 指令和 TOML。"""
        if not group_id:
            return await self.get_default_sign_config()
        rules = await self.get_group_rules(group_id)
        defaults = await self.get_default_sign_config() if rules.base_points is None else self.config.sign
        return rules.apply_sign(defaults)

    async def set_sign_base_points(self, points: int) -> None:
        if not 0 <= points <= MAX_SIGN_BASE_POINTS:
            raise ValueError(f"签到基础积分必须在 0-{MAX_SIGN_BASE_POINTS:,} 之间")
        await self.set_setting("sign_base_points", str(points))

    async def clear_sign_points_override(self) -> None:
        await self.execute_commit("DELETE FROM plugin_settings WHERE key = 'sign_base_points'")

    async def adjust_user_points(self, user_id: str, group_id: str, amount: int) -> None:
        def _adjust(cursor: sqlite3.Cursor) -> None:
            cursor.execute(
                """
                INSERT INTO users (user_id, points, created_at) VALUES (?, MAX(0, ?), ?)
                ON CONFLICT(user_id) DO UPDATE SET points = MAX(0, users.points + ?)
                """,
                (self.user_key(user_id, group_id), amount, time.time(), amount),
            )

        await self.run_in_transaction(_adjust)

    async def reset_user_sign(self, user_id: str, group_id: str) -> bool:
        rowcount = await self.execute_rowcount(
            """
            UPDATE users SET total_sign_days = 0, consecutive_sign_days = 0, last_sign_time = 0
            WHERE user_id = ?
            """,
            (self.user_key(user_id, group_id),),
        )
        return rowcount > 0

    async def get_group_rules(self, group_id: str) -> GroupRuleOverrides:
        row = await self.fetchone(f"SELECT {_GROUP_RULE_COLUMNS} FROM feed_group_rules WHERE group_id = ?", (group_id,))
        if row is None:
            return GroupRuleOverrides()
        values = dict(zip(_GROUP_RULE_FIELDS, row, strict=True))
        if values["mute_commands"] is not None:
            values["mute_commands"] = bool(values["mute_commands"])
        return GroupRuleOverrides.model_validate(values)

    async def save_group_rules(self, group_id: str, rules: GroupRuleOverrides) -> None:
        """替换本群覆盖值；变更衰减率前先按旧规则结算。"""
        def _save(cursor: sqlite3.Cursor) -> None:
            row = cursor.execute(
                "SELECT satiety_decay_rate FROM feed_group_rules WHERE group_id = ?", (group_id,)
            ).fetchone()
            default_rate = self.config.bot_attr.satiety_decay_rate
            old_rate = row[0] if row is not None and row[0] is not None else default_rate
            new_rate = rules.satiety_decay_rate if rules.satiety_decay_rate is not None else default_rate
            if old_rate != new_rate:
                self._settle_satiety(cursor, group_id=group_id)
            if not rules.model_dump(exclude_none=True):
                cursor.execute("DELETE FROM feed_group_rules WHERE group_id = ?", (group_id,))
                return
            cursor.execute(
                f"""
                INSERT INTO feed_group_rules (group_id, {_GROUP_RULE_COLUMNS})
                VALUES (:group_id, {_GROUP_RULE_PLACEHOLDERS})
                ON CONFLICT(group_id) DO UPDATE SET {_GROUP_RULE_UPDATES}
                """,
                {"group_id": group_id, **rules.model_dump()},
            )

        await self.run_in_transaction(_save)

    async def should_ignore_group_commands(self, group_id: str) -> bool:
        [(suspended, mute_override, quiet_override)] = await self.execute(
            """
            SELECT feed_groups.authorization_suspended, feed_group_rules.mute_commands, feed_group_rules.quiet_hours
            FROM (SELECT ? AS group_id) AS target
            LEFT JOIN feed_groups USING (group_id)
            LEFT JOIN feed_group_rules USING (group_id)
            """,
            (group_id,),
        )
        if suspended:
            return True
        defaults = self.config.bot_attr
        mute_commands = defaults.mute_commands if mute_override is None else bool(mute_override)
        period = defaults.quiet_hours if quiet_override is None else quiet_override
        return mute_commands and in_quiet_hours(period)

    def _settle_satiety(self, cursor: sqlite3.Cursor, *, group_id: str | None = None) -> None:
        params: Dict[str, Any] = {"now": time.time(), "default_rate": self.config.bot_attr.satiety_decay_rate}
        where = "satiety >= 0 AND last_decay_time < :now"
        if group_id is not None:
            where += " AND group_id = :group_id"
            params["group_id"] = group_id
        cursor.execute(
            f"UPDATE feed_groups SET satiety = {_SATIETY_AFTER_DECAY}, last_decay_time = :now WHERE {where}",
            params,
        )

    async def apply_satiety_decay_batch(self) -> None:
        """按各群当前的衰减率批量结算饱食度。"""
        await self.run_in_transaction(self._settle_satiety)

    async def reload_config(self, config: FeedBotConfig) -> None:
        """热更新全局默认衰减率前，先结算各群已过去的时间。"""
        def _reload() -> None:
            with self._lock:
                if self._db is None:
                    raise RuntimeError("数据库未初始化")
                if self.config.bot_attr.satiety_decay_rate != config.bot_attr.satiety_decay_rate:
                    self._settle_satiety(self._db.cursor())
                self.config = config

        await asyncio.to_thread(_reload)

    def get_satiety_in_transaction(
        self, cursor: sqlite3.Cursor, group_id: str, now: float, *, initialize: bool = False
    ) -> float:
        """在调用者的事务中读取含衰减的饱食度，已有值不写回。"""
        attr = self.config.bot_attr
        row = cursor.execute(
            f"SELECT {_SATIETY_AFTER_DECAY} FROM feed_groups WHERE group_id = :group_id AND satiety >= 0",
            {"group_id": group_id, "now": now, "default_rate": attr.satiety_decay_rate},
        ).fetchone()
        if row is not None:
            return row[0]

        initial_override = cursor.execute(
            "SELECT initial_satiety FROM feed_group_rules WHERE group_id = ?", (group_id,)
        ).fetchone()
        if initial_override is None or initial_override[0] is None:
            initial = attr.initial_satiety
        else:
            initial = initial_override[0]
        if initialize:
            cursor.execute(
                """
                INSERT INTO feed_groups (group_id, enabled, satiety, last_decay_time, created_at)
                VALUES (?, 0, ?, ?, ?)
                ON CONFLICT(group_id) DO UPDATE SET
                    satiety = excluded.satiety, last_decay_time = excluded.last_decay_time
                """,
                (group_id, initial, now, now),
            )
        return initial

    async def get_satiety(self, group_id: str, *, initialize: bool = True) -> float:
        """读取群饱食度，可选择是否初始化尚未记录饱食度的群。"""
        def _get_satiety(cursor: sqlite3.Cursor) -> float:
            return self.get_satiety_in_transaction(cursor, group_id, time.time(), initialize=initialize)

        return await self.run_in_transaction(_get_satiety)

    async def set_satiety(self, value: float, group_id: str) -> None:
        """设置群饱食度（钳位到 0-100）。"""
        value = max(0.0, min(100.0, value))
        now = time.time()
        await self.execute_commit(
            """
            INSERT INTO feed_groups (group_id, enabled, satiety, last_seek_feed_time, last_decay_time, created_at)
            VALUES (?, 0, ?, 0, ?, ?)
            ON CONFLICT(group_id) DO UPDATE SET satiety = ?, last_decay_time = ?
            """,
            (group_id, value, now, now, value, now),
        )

    async def add_shop_item(
        self, name: str, price: int, satiety_bonus: float, *, group_id: str = "",
        emoji: str = "", description: str = "", created_by: str,
    ) -> bool:
        scope = "group" if group_id else "global"

        def _add(cursor: sqlite3.Cursor) -> bool:
            cursor.execute(
                """
                INSERT INTO shop_items (name, emoji, description, price, scope, group_id,
                                        is_on_sale, satiety_bonus, created_by, created_at)
                SELECT ?, ?, ?, ?, ?, ?, 1, ?, ?, ?
                WHERE NOT EXISTS (
                    SELECT 1 FROM shop_items WHERE name = ? AND scope = ? AND group_id = ? AND is_on_sale = 1
                )
                """,
                (name, emoji, description, price, scope, group_id, satiety_bonus, created_by, time.time(),
                 name, scope, group_id),
            )
            return cursor.rowcount > 0

        return await self.run_in_transaction(_add)

    async def archive_shop_item(self, name: str, group_id: str = "", *, item_id: int | None = None) -> bool:
        scope = "group" if group_id else "global"
        rowcount = await self.execute_rowcount(
            """
            UPDATE shop_items SET is_on_sale = 0 WHERE name = ? AND scope = ? AND group_id = ?
              AND (? IS NULL OR (item_id = ? AND is_on_sale = 1))
            """,
            (name, scope, group_id, item_id, item_id),
        )
        return rowcount > 0

    async def set_item_satiety(
        self, name: str, value: float, group_id: str = "", *, item_id: int | None = None,
    ) -> bool:
        scope = "group" if group_id else "global"
        rowcount = await self.execute_rowcount(
            """
            UPDATE shop_items SET satiety_bonus = ? WHERE name = ? AND scope = ? AND group_id = ?
              AND is_on_sale = 1 AND (? IS NULL OR item_id = ?)
            """,
            (value, name, scope, group_id, item_id, item_id),
        )
        return rowcount > 0

    async def find_shop_item(self, item_name: str, group_id: str) -> dict[str, Any] | None:
        """查找道具：优先本群专属，其次全局。"""

        # 优先查找群内道具
        if group_id:
            row = await self.fetchone(
                """
                SELECT item_id, name, emoji, description, price, feed_reply_hint,
                       category, satiety_bonus, scope, group_id
                FROM shop_items
                WHERE name = ? AND scope = 'group' AND group_id = ? AND is_on_sale = 1
                """,
                (item_name, group_id),
            )
            if row:
                return self._row_to_item_dict(row)

        # 其次查找全局道具
        row = await self.fetchone(
            """
            SELECT item_id, name, emoji, description, price, feed_reply_hint,
                   category, satiety_bonus, scope, group_id
            FROM shop_items
            WHERE name = ? AND scope = 'global' AND is_on_sale = 1
            """,
            (item_name,),
        )
        if row:
            return self._row_to_item_dict(row)

        return None

    @staticmethod
    def _row_to_item_dict(row: tuple[Any, ...]) -> dict[str, Any]:
        """将数据库行转为道具字典。"""
        return {
            "item_id": row[0],
            "name": row[1],
            "emoji": row[2],
            "description": row[3],
            "price": row[4],
            "feed_reply_hint": row[5],
            "category": row[6],
            "satiety_bonus": row[7],
            "scope": row[8],
            "group_id": row[9],
        }

    # ---- 群管理员持久化 ----

    @staticmethod
    def _parse_admin_str(raw: str) -> list[str]:
        """解析逗号/空格分隔的管理员列表字符串。"""
        return [s.strip() for s in raw.replace(",", " ").split() if s.strip()]

    @staticmethod
    def _serialize_admin_list(admins: list[str]) -> str:
        """将管理员列表序列化为逗号分隔字符串。"""
        return ", ".join(admins)

    async def get_group_admins(self, group_id: str) -> list[str]:
        """获取群的管理员列表。若群记录不存在则返回空列表。"""
        row = await self.fetchone(
            "SELECT group_admin_users FROM feed_groups WHERE group_id = ?",
            (group_id,),
        )
        if row is None or not row[0]:
            return []
        return self._parse_admin_str(row[0])

    async def get_enabled_group_ids(self) -> set[str]:
        """获取数据库中已启用的群号。"""
        rows = await self.execute(
            "SELECT group_id FROM feed_groups WHERE enabled = 1 AND authorization_suspended = 0 AND group_id != ''"
        )
        return {str(row[0]) for row in rows}

    async def set_group_authorization_suspended(self, group_id: str, suspended: bool) -> bool:
        """停用或恢复已授权的群，不更改已保存的群权限。"""
        changed = await self.execute_rowcount(
            "UPDATE feed_groups SET authorization_suspended = ? WHERE group_id = ? AND enabled = 1",
            (suspended, group_id),
        )
        return changed > 0

    async def qq_admin_management_enabled(self, group_id: str) -> bool:
        row = await self.fetchone(
            """
            SELECT 1 FROM feed_groups
            WHERE group_id = ? AND enabled = 1 AND authorization_suspended = 0
                AND COALESCE(qq_admin_management_override, ?) = 1
            """,
            (group_id, self.config.filter.qq_admin_management),
        )
        return row is not None

    async def set_qq_admin_management(self, group_id: str, allowed: bool | None) -> bool:
        changed = await self.execute_rowcount(
            """
            UPDATE feed_groups SET qq_admin_management_override = ?
            WHERE group_id = ? AND enabled = 1 AND authorization_suspended = 0
            """,
            (allowed, group_id),
        )
        return changed > 0

    async def list_groups(self) -> List[Tuple[str, bool, bool, List[str], bool | None]]:
        rows = await self.execute(
            """
            SELECT group_id, enabled, authorization_suspended, group_admin_users, qq_admin_management_override
            FROM feed_groups WHERE group_id != ''
            UNION ALL
            SELECT group_id, 0, 0, '', NULL FROM feed_group_rules
            WHERE NOT EXISTS (SELECT 1 FROM feed_groups WHERE feed_groups.group_id = feed_group_rules.group_id)
            ORDER BY group_id
            """
        )
        return [
            (
                group_id, bool(enabled) and not suspended, bool(suspended), self._parse_admin_str(admins),
                None if qq_override is None else bool(qq_override),
            )
            for group_id, enabled, suspended, admins, qq_override in rows
        ]

    async def set_group_admins(self, group_id: str, admins: list[str]) -> None:
        """设置群的管理员列表（覆盖写入）。若群记录不存在则创建。"""
        raw = self._serialize_admin_list(admins)
        now = time.time()
        await self.execute_commit(
            """
            INSERT INTO feed_groups (group_id, enabled, satiety, last_seek_feed_time, last_decay_time, group_admin_users, created_at)
            VALUES (?, 1, -1, 0, 0, ?, ?)
            ON CONFLICT(group_id) DO UPDATE SET enabled = 1, group_admin_users = ?
            """,
            (group_id, raw, now, raw),
        )

    async def add_group_admin(self, group_id: str, user_id: str) -> bool:
        """追加群管理员，若群已停用则拒绝授权。"""
        return await self._change_group_admin(group_id, user_id, grant=True)

    async def remove_group_admin(self, group_id: str, user_id: str) -> bool:
        """移除群管理员。"""
        return await self._change_group_admin(group_id, user_id, grant=False)

    async def _change_group_admin(self, group_id: str, user_id: str, *, grant: bool) -> bool:
        def _change(cursor: sqlite3.Cursor) -> bool:
            cursor.execute(
                "SELECT group_admin_users, authorization_suspended FROM feed_groups WHERE group_id = ?",
                (group_id,),
            )
            row = cursor.fetchone()
            admins = self._parse_admin_str(row[0]) if row else []
            if grant:
                if row is not None and row[1]:
                    return False
                if user_id not in admins:
                    admins.append(user_id)
                cursor.execute(
                    """
                    INSERT INTO feed_groups (group_id, enabled, group_admin_users, created_at) VALUES (?, 1, ?, ?)
                    ON CONFLICT(group_id) DO UPDATE SET enabled = 1, group_admin_users = excluded.group_admin_users
                    """,
                    (group_id, self._serialize_admin_list(admins), time.time()),
                )
                return True
            if user_id not in admins:
                return False
            admins.remove(user_id)
            cursor.execute(
                "UPDATE feed_groups SET group_admin_users = ? WHERE group_id = ?",
                (self._serialize_admin_list(admins), group_id),
            )
            return True

        return await self.run_in_transaction(_change)

    async def initialize_group_admins_from_config(self, config: FeedBotConfig) -> None:
        """使用 config.toml 初始化尚未授权的群。

        已授权群（包括已停用群）保留数据库中的状态和管理员列表。
        """
        for item in config.filter.group_admins:
            gid = item.gid()
            if not gid:
                continue

            config_admins = item.admin_list()

            # 仅初始化尚未授权的群，避免覆盖指令维护的管理员列表。
            row = await self.fetchone(
                "SELECT enabled FROM feed_groups WHERE group_id = ?",
                (gid,),
            )
            if row is None or not row[0]:
                await self.set_group_admins(gid, config_admins)
