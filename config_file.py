"""插件配置文件的局部保存、校验和中文注释。"""

from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Lock
from typing import Any, Dict, List, Tuple

import re

from tomlkit import TOMLDocument, aot, array, inline_table, parse, table
from tomlkit.items import AoT, InlineTable, Item, Table

from .config import FeedBotConfig, GroupAdminEntry, LEGACY_SIGN_CAP_KEY, MAX_SIGN_BASE_POINTS
from .group_rules import validate_quiet_hours

CONFIG_PATH = Path(__file__).resolve().with_name("config.toml")


def _comment(item: Item, text: str) -> None:
    existing = item.trivia.comment.removeprefix("#").strip()
    if text not in existing:
        item.comment(f"{existing} | {text}" if existing else text)


def _apply_labels(section: Table, model: type) -> None:
    for key, field in model.model_fields.items():
        if key not in section:
            continue
        item = section.item(key)
        label = field.json_schema_extra["label"]
        help_text = f"{label}：{field.description}"
        if isinstance(item, AoT):
            for entry in item:
                _comment(entry, help_text)
                _apply_labels(entry, GroupAdminEntry)
        else:
            _comment(item, help_text)


def _localize(document: TOMLDocument) -> None:
    for name, field in FeedBotConfig.model_fields.items():
        if name not in document:
            continue
        model = field.annotation
        section = document.item(name)
        _comment(section, model.__ui_label__)
        if isinstance(section, Table):
            _apply_labels(section, model)


def _replace_group_entries(section: Table | InlineTable, groups: List[GroupAdminEntry]) -> None:
    existing = section.item("group_admins") if "group_admins" in section else []
    saved_groups = {}
    for entry in existing:
        saved_groups.setdefault(str(entry.get("group_id", "")).strip(), entry)

    if isinstance(section, InlineTable):
        updated = array()
        for group in groups:
            entry = inline_table()
            entry.update(saved_groups.get(group.gid(), {}))
            entry.update(group.model_dump())
            updated.append(entry)
    elif groups:
        updated = aot()
        for index, group in enumerate(groups):
            saved_entry = saved_groups.get(group.gid())
            entry = saved_entry if isinstance(saved_entry, Table) else table()
            if saved_entry is not None and not isinstance(saved_entry, Table):
                entry.update(saved_entry)
            for key, value in group.model_dump().items():
                if entry.get(key) != value:
                    entry[key] = value
            if index == 0 and isinstance(existing, Item) and not isinstance(existing, AoT):
                old_comment = existing.trivia.comment.removeprefix("#").strip()
                if old_comment:
                    _comment(entry, old_comment)
            updated.append(entry)
    else:
        updated = array()

    section["group_admins"] = updated


class FeedConfigFile:
    """以插件自己的 TOML 为准，只保存用户提交的配置项。"""

    def __init__(self, path: Path = CONFIG_PATH) -> None:
        self.path = path.resolve()
        self._lock = Lock()

    def _read(self) -> Tuple[bytes, TOMLDocument]:
        source = self.path.read_bytes()
        return source, parse(source.decode("utf-8"))

    def snapshot(self) -> Tuple[FeedBotConfig, str]:
        source, document = self._read()
        return FeedBotConfig.model_validate(document.unwrap()), sha256(source).hexdigest()

    def localize(self) -> None:
        with self._lock:
            source, document = self._read()
            _localize(document)
            self._write(source, document)

    def save(self, revision: str, settings: Dict[str, Any]) -> FeedBotConfig:
        with self._lock:
            source, document = self._read()
            if sha256(source).hexdigest() != revision:
                raise ValueError("配置文件已被修改，请刷新基础配置后再保存。")

            raw = document.unwrap()
            for name, changes in settings.items():
                if name == "plugin" or name not in FeedBotConfig.model_fields or not isinstance(changes, dict):
                    raise ValueError("包含不可编辑的配置项。")
                fields = FeedBotConfig.model_fields[name].annotation.model_fields
                if changes.keys() - fields.keys():
                    raise ValueError("包含不可编辑的配置项。")
                raw.setdefault(name, {}).update(changes)
            sign_changes = settings.get("sign", {})
            replace_sign_cap = "max_sign_points" in sign_changes
            if replace_sign_cap:
                raw["sign"].pop(LEGACY_SIGN_CAP_KEY, None)

            config = FeedBotConfig.model_validate(raw)
            if "base_points" in sign_changes and not 0 <= config.sign.base_points <= MAX_SIGN_BASE_POINTS:
                raise ValueError(f"签到基础积分必须在 0–{MAX_SIGN_BASE_POINTS:,} 之间。")
            if "quiet_hours" in settings.get("bot_attr", {}):
                config.bot_attr.quiet_hours = validate_quiet_hours(config.bot_attr.quiet_hours)
            if "group_admins" in settings.get("filter", {}):
                ids = [group.gid() for group in config.filter.group_admins]
                if any(not group_id or re.search(r"[\s,，:|]", group_id) for group_id in ids):
                    raise ValueError("首次授权需要填写有效的群号。")
                if len(ids) != len(set(ids)):
                    raise ValueError("首次授权的群号不能重复。")

            validated = config.model_dump()
            for name, changes in settings.items():
                if name not in document:
                    document[name] = table()
                section = document.item(name)
                values = validated[name]
                if name == "sign" and replace_sign_cap and LEGACY_SIGN_CAP_KEY in section:
                    del section[LEGACY_SIGN_CAP_KEY]
                for key in changes:
                    if name == "filter" and key == "group_admins":
                        _replace_group_entries(section, config.filter.group_admins)
                    elif section.get(key) != values[key]:
                        section[key] = values[key]

            _localize(document)
            self._write(source, document)
            return config

    def _write(self, source: bytes, document: TOMLDocument) -> None:
        content = document.as_string().encode("utf-8")
        if content == source:
            return
        with NamedTemporaryFile(dir=self.path.parent, prefix=".feed-config-", delete=False) as handle:
            temporary = Path(handle.name)
            try:
                handle.write(content)
                handle.close()
                if self.path.read_bytes() != source:
                    raise ValueError("配置文件已被修改，请刷新基础配置后再保存。")
                temporary.replace(self.path)
            finally:
                handle.close()
                temporary.unlink(missing_ok=True)
