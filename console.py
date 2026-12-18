"""Пульт-консоль Telegram-бота Hermes: агенты (профили) → чаты → подключение.

Работает поверх штатного Telegram-адаптера профиля default. Для других
профилей открывает отдельное WS-подключение к тому же gateway-процессу
(GatewayClient из hermes_cli.gateway_client, тот же путь, что у Desktop/CLI)
под ``_async_profile_runtime_scope`` профиля.

Данные чатов и история читаются напрямую из state.db профилей (read-only
SQLite), поэтому в списке видны и kanban/worker-чаты, которые скрывает
session.list. Живой поток ответа собирается опросом ``session.events.since``
(~раз в секунду) — кольцо событий gateway хранит дельты/вызовы инструментов
последнего хода, так что при возврате в уже идущий чат начало потока можно
восстановить, насколько оно ещё в кольце.
"""
from __future__ import annotations

import asyncio
import base64
import contextlib
import html
import json
import logging
import os
import sqlite3
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger("hermes.plugins.tg_console")

PAGE_SIZE = 8
CB_PREFIX = "tg:"
EXCLUDED_SOURCES = {"cron", "oneshot", "tool", "subagent", "curator", "batch", "webhook", "system"}
TEXT_LIMIT = 3600
POLL_INTERVAL_RUNNING = 1.0
POLL_INTERVAL_IDLE = 1.5
EDIT_MIN_INTERVAL = 0.9
MAX_ATTACH_BYTES = 20 * 1024 * 1024
APPROVAL_TIMEOUT_S = 25 * 60  # 25 минут ожидания ответа на запрос подтверждения
APPROVAL_POLL_S = 2.0
CARD_KEEP_S = 3 * 86400  # старые закрытые карточки чистим из state.json

CMD_CHOICES = {
    "once": "✅ Разрешить один раз",
    "session": "✅ Разрешить в этой сессии",
    "always": "✅ Разрешить всегда",
    "deny": "❌ Отклонить",
}


# ────────────────────────── пути и профили ──────────────────────────

def _root() -> Path:
    try:
        from hermes_constants import get_default_hermes_root

        return Path(get_default_hermes_root())
    except Exception:
        base = os.environ.get("LOCALAPPDATA") or str(Path.home() / "AppData/Local")
        return Path(base) / "hermes"


def profile_home(profile: str) -> Path:
    return _root() if profile == "default" else _root() / "profiles" / profile


def profile_db(profile: str) -> Path:
    return profile_home(profile) / "state.db"


def list_agents() -> list[str]:
    agents = ["default"]
    pdir = _root() / "profiles"
    if pdir.is_dir():
        for d in sorted(pdir.iterdir(), key=lambda p: p.name):
            if d.is_dir() and ((d / "state.db").exists() or (d / "config.yaml").exists()):
                agents.append(d.name)
    return agents


_AGENT_DESC_CACHE: dict[str, str] = {}


def agent_description(profile: str) -> str:
    if profile in _AGENT_DESC_CACHE:
        return _AGENT_DESC_CACHE[profile]
    desc = ""
    try:
        for name in ("profile.yaml", "profile.yml"):
            p = profile_home(profile) / name
            if p.is_file():
                raw = p.read_text(encoding="utf-8", errors="replace")
                try:
                    import yaml  # type: ignore

                    data = yaml.safe_load(raw) or {}
                    if isinstance(data, dict):
                        desc = str(data.get("description") or data.get("label") or "").strip()
                except Exception:
                    for line in raw.splitlines():
                        if line.strip().lower().startswith("description:"):
                            desc = line.split(":", 1)[1].strip().strip("'\"")
                            break
                break
    except Exception:
        desc = ""
    _AGENT_DESC_CACHE[profile] = desc
    return desc


# ────────────────────────── форматирование времени ──────────────────────────

def _plural(n: int, one: str, few: str, many: str) -> str:
    n = abs(int(n))
    if n % 10 == 1 and n % 100 != 11:
        return one
    if 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14:
        return few
    return many


def rel_age(ts: float, now: Optional[float] = None) -> str:
    if not ts or ts <= 0:
        return "нет данных"
    now = time.time() if now is None else now
    d = max(0.0, now - ts)
    if d < 45:
        return "только что"
    if d < 3600:
        m = int(d // 60)
        return f"{m} {_plural(m, 'минуту', 'минуты', 'минут')}"
    if d < 86400:
        return f"{int(d // 3600)} ч"
    days = int(d // 86400)
    if days < 30:
        return f"{days} д"
    if days < 365:
        return f"{days // 30} мес"
    return f"{days // 365} г"


def exact_time(ts: float) -> str:
    try:
        dt = datetime.fromtimestamp(float(ts))
    except Exception:
        return "—"
    if dt.year == datetime.now().year:
        return dt.strftime("%d.%m %H:%M")
    return dt.strftime("%d.%m.%Y %H:%M")


def age_label(ts: float, now: Optional[float] = None) -> str:
    if not ts or ts <= 0:
        return "нет данных"
    return f"{rel_age(ts, now)} ({exact_time(ts)})"


def _clock(ts: float) -> str:
    try:
        return datetime.fromtimestamp(float(ts)).strftime("%H:%M")
    except Exception:
        return "--:--"


def _short_time(ts: Any) -> str:
    try:
        v = float(ts)
    except (TypeError, ValueError):
        return "—"
    if v <= 0:
        return "—"
    return datetime.fromtimestamp(v).strftime("%d.%m %H:%M")


def _fnum(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


# ────────────────────────── SQLite (read-only) ──────────────────────────

def _connect_ro(profile: str) -> Optional[sqlite3.Connection]:
    db = profile_db(profile)
    if not db.is_file():
        return None
    try:
        conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=2.0)
        conn.row_factory = sqlite3.Row
        return conn
    except Exception as exc:
        logger.debug("tg-console: cannot open %s: %s", db, exc)
        return None


def _content_text(content: Any) -> str:
    if content is None:
        return ""
    if isinstance(content, bytes):
        content = content.decode("utf-8", "replace")
    s = str(content)
    stripped = s.lstrip()
    if stripped.startswith("[") or stripped.startswith("{"):
        try:
            obj = json.loads(s)
            if isinstance(obj, list):
                parts = []
                for p in obj:
                    if isinstance(p, dict) and p.get("type") in ("text", "input_text"):
                        parts.append(str(p.get("text") or ""))
                if parts:
                    return "\n".join(parts)
        except Exception:
            pass
    return s


def _clip(text: str, limit: int) -> str:
    text = text or ""
    if len(text) <= limit:
        return text
    return text[: max(0, limit - 1)].rstrip() + "…"


def _one_line(text: str, limit: int = 70) -> str:
    text = " ".join((text or "").split())
    return _clip(text, limit)


def _first_user_text(conn: sqlite3.Connection, sid: str) -> str:
    try:
        row = conn.execute(
            "SELECT substr(content, 1, 600) AS content FROM messages "
            "WHERE session_id = ? AND role = 'user' ORDER BY id ASC LIMIT 1",
            (sid,),
        ).fetchone()
        if not row:
            return ""
        return _one_line(_content_text(row["content"]), 70)
    except Exception:
        return ""


def session_rows(profile: str) -> list[dict[str, Any]]:
    conn = _connect_ro(profile)
    if conn is None:
        return []
    try:
        rows = conn.execute(
            "SELECT id, title, source, created_source, started_at, last_activity_at, message_count, "
            "tool_call_count, archived, hidden, cwd, profile_name, chat_type "
            "FROM sessions ORDER BY COALESCE(CAST(last_activity_at AS REAL), CAST(started_at AS REAL), 0) DESC "
            "LIMIT 400"
        ).fetchall()
        out: list[dict[str, Any]] = []
        placeholders = sorted(EXCLUDED_SOURCES)
        for r in rows:
            d = dict(r)
            if d.get("archived") not in (0, None, "0", False):
                continue
            src = str(d.get("source") or "")
            if src in EXCLUDED_SOURCES:
                continue
            if int(d.get("message_count") or 0) <= 0:
                continue
            ts = _fnum(d.get("last_activity_at")) or _fnum(d.get("started_at"))
            title = str(d.get("title") or "").strip()
            if not title:
                title = _first_user_text(conn, str(d["id"])) or ""
            if not title:
                title = f"Чат {str(d['id'])[:8]}"
            out.append(
                {
                    "id": str(d["id"]),
                    "title": title,
                    "source": src,
                    "ts": ts,
                    "message_count": int(d.get("message_count") or 0),
                    "tool_call_count": int(d.get("tool_call_count") or 0),
                    "cwd": str(d.get("cwd") or ""),
                    "chat_type": str(d.get("chat_type") or ""),
                    "profile_name": str(d.get("profile_name") or profile),
                }
            )
        _ = placeholders
        return out
    except Exception as exc:
        logger.debug("tg-console: session_rows(%s) failed: %s", profile, exc)
        return []
    finally:
        with contextlib.suppress(Exception):
            conn.close()


def kanban_board_db(board: str) -> Path:
    board = (board or "default").strip() or "default"
    if board == "default":
        return _root() / "kanban.db"
    return _root() / "kanban" / "boards" / board / "kanban.db"


def kanban_task_info(board: str, task_id: str) -> dict[str, Any]:
    """Задача доски kanban (read-only): статус, assignee, workspace, настройки воркера."""
    db = kanban_board_db(board)
    if not task_id or not db.is_file():
        return {}
    try:
        conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=2.0)
        conn.row_factory = sqlite3.Row
        try:
            row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        finally:
            conn.close()
        if not row:
            return {}
        d = dict(row)
        skills = d.get("skills")
        if isinstance(skills, str):
            try:
                d["skills"] = json.loads(skills) if skills.strip() else []
            except Exception:
                d["skills"] = []
        return d
    except Exception as exc:
        logger.debug("tg-console: kanban_task_info(%s,%s) failed: %s", board, task_id, exc)
        return {}


def kanban_session_info(profile: str, sid: str) -> Optional[dict[str, Any]]:
    """Если сессия — kanban-воркер, вернуть {board, task_id, run_id, ...задача}."""
    conn = _connect_ro(profile)
    if conn is None:
        return None
    try:
        row = conn.execute(
            "SELECT payload_json FROM session_admissions "
            "WHERE target_session_id = ? AND payload_json LIKE '%kanban_card_v1%' "
            "ORDER BY seq DESC LIMIT 1",
            (sid,),
        ).fetchone()
        if not row:
            return None
        try:
            payload = json.loads(row["payload_json"] or "{}")
        except Exception:
            return None
        card = payload.get("kanban_card_v1") if isinstance(payload, dict) else None
        if not isinstance(card, dict) or not card.get("task_id"):
            return None
        board = str(card.get("board") or "default")
        task_id = str(card.get("task_id"))
        info: dict[str, Any] = {
            "board": board,
            "task_id": task_id,
            "run_id": card.get("run_id"),
            "profile": profile,
        }
        info.update(kanban_task_info(board, task_id))
        return info
    except Exception as exc:
        logger.debug("tg-console: kanban_session_info(%s,%s) failed: %s", profile, sid, exc)
        return None
    finally:
        with contextlib.suppress(Exception):
            conn.close()


_KANBAN_INFO_CACHE: dict[tuple[str, str], tuple[float, Optional[dict[str, Any]]]] = {}


def kanban_info_cached(profile: str, sid: str) -> Optional[dict[str, Any]]:
    key = (profile, sid)
    now = time.time()
    hit = _KANBAN_INFO_CACHE.get(key)
    if hit and now - hit[0] < 30.0:
        return hit[1]
    info = kanban_session_info(profile, sid)
    if len(_KANBAN_INFO_CACHE) > 500:
        _KANBAN_INFO_CACHE.clear()
    _KANBAN_INFO_CACHE[key] = (now, info)
    return info


def _hermes_exe_argv() -> list[str]:
    exe = _root() / "bin" / ("hermes.exe" if os.name == "nt" else "hermes")
    if exe.is_file():
        return [str(exe)]
    import shutil

    found = shutil.which("hermes")
    if found:
        return [found]
    return [sys.executable, "-m", "hermes_cli.main"]


async def kanban_create_followup(
    info: dict[str, Any], text: str, *, source_sid: str
) -> dict[str, Any]:
    """Создать карточку-продолжение на доске (parent = исходная задача, как kanban, не транскрипт)."""
    board = str(info.get("board") or "default")
    task_id = str(info.get("task_id") or "")
    orig_title = str(info.get("title") or "").strip() or task_id
    assignee = str(info.get("assignee") or info.get("profile") or "").strip()
    one = _one_line(text, 60)
    title = _clip(f"Продолжение: {orig_title} — {one}", 150)
    body = "\n".join(
        [
            "Продолжение задачи из Telegram-чата.",
            f"Исходная карточка: {task_id} — {orig_title} (доска {board}).",
            f"Исходная сессия: {source_sid}",
            "",
            "Сообщение пользователя (продолжить работу по исходной задаче):",
            "---",
            text.strip(),
            "---",
            f"Контекст исходной карточки: hermes kanban --board {board} show {task_id}",
        ]
    )
    argv = [
        *_hermes_exe_argv(),
        "kanban", "--board", board, "create", title,
        "--body-file", "-", "--json", "--created-by", "telegram",
    ]
    if assignee:
        argv += ["--assignee", assignee]
    if task_id:
        argv += ["--parent", task_id]
    wk = str(info.get("workspace_kind") or "")
    wp = str(info.get("workspace_path") or "")
    if wk == "dir" and wp:
        argv += ["--workspace", f"dir:{wp}"]
    elif wk == "scratch":
        argv += ["--workspace", "scratch"]
    elif wk == "worktree":
        argv += ["--workspace", "worktree"]
        if info.get("branch_name"):
            argv += ["--branch", str(info["branch_name"])]
    if info.get("tenant"):
        argv += ["--tenant", str(info["tenant"])]
    if info.get("model_override"):
        argv += ["--model", str(info["model_override"])]
    if info.get("provider_override"):
        argv += ["--provider", str(info["provider_override"])]
    try:
        prio = int(info.get("priority") or 0)
    except (TypeError, ValueError):
        prio = 0
    if prio >= 0:
        argv += ["--priority", str(prio)]
    skills = info.get("skills") or []
    if isinstance(skills, list):
        for sk in skills:
            if sk:
                argv += ["--skill", str(sk)]
    if info.get("max_runtime_seconds"):
        with contextlib.suppress(Exception):
            argv += ["--max-runtime", str(int(float(info["max_runtime_seconds"])))]
    try:
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
    except Exception as exc:
        raise RuntimeError(f"не удалось запустить hermes kanban: {exc}") from exc
    try:
        out, err = await asyncio.wait_for(proc.communicate(body.encode("utf-8")), timeout=60.0)
    except asyncio.TimeoutError:
        with contextlib.suppress(Exception):
            proc.kill()
        raise RuntimeError("таймаут создания карточки kanban") from None
    out_s = out.decode("utf-8", "replace").strip()
    err_s = err.decode("utf-8", "replace").strip()
    if proc.returncode != 0:
        raise RuntimeError(_clip((err_s or out_s or f"код {proc.returncode}").strip(), 300))
    data: Optional[dict[str, Any]] = None
    candidates = [out_s]
    first_brace = out_s.find("{")
    last_brace = out_s.rfind("}")
    if 0 <= first_brace < last_brace:
        candidates.insert(0, out_s[first_brace : last_brace + 1])
    for candidate in candidates:
        if not candidate:
            continue
        with contextlib.suppress(Exception):
            parsed = json.loads(candidate)
            if isinstance(parsed, dict):
                data = parsed
                break
        if data is not None:
            break
    if data is None:
        for line in reversed(out_s.splitlines()):
            line = line.strip()
            if line.startswith("{"):
                with contextlib.suppress(Exception):
                    parsed = json.loads(line)
                    if isinstance(parsed, dict):
                        data = parsed
                if data is not None:
                    break
    if data is None:
        raise RuntimeError("не удалось разобрать ответ kanban: " + _clip(out_s, 200))
    return data


def session_meta(profile: str, sid: str) -> dict[str, Any]:
    conn = _connect_ro(profile)
    if conn is None:
        return {}
    try:
        row = conn.execute(
            "SELECT id, title, source, created_source, started_at, last_activity_at, message_count, "
            "tool_call_count, archived, hidden, cwd, profile_name, model, chat_type, "
            "input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, reasoning_tokens, "
            "estimated_cost_usd, actual_cost_usd, cost_status, billing_provider, api_call_count, ended_at "
            "FROM sessions WHERE id = ?",
            (sid,),
        ).fetchone()
        if not row:
            return {}
        d = dict(row)
        ts = _fnum(d.get("last_activity_at")) or _fnum(d.get("started_at"))
        title = str(d.get("title") or "").strip() or _first_user_text(conn, sid) or f"Чат {sid[:8]}"
        return {
            "id": str(d["id"]),
            "title": title,
            "source": str(d.get("source") or ""),
            "created_source": str(d.get("created_source") or ""),
            "ts": ts,
            "started_at": _fnum(d.get("started_at")),
            "ended_at": _fnum(d.get("ended_at")),
            "message_count": int(d.get("message_count") or 0),
            "tool_call_count": int(d.get("tool_call_count") or 0),
            "cwd": str(d.get("cwd") or ""),
            "profile_name": str(d.get("profile_name") or profile),
            "model": str(d.get("model") or ""),
            "chat_type": str(d.get("chat_type") or ""),
            "input_tokens": int(_fnum(d.get("input_tokens"))),
            "output_tokens": int(_fnum(d.get("output_tokens"))),
            "cache_read_tokens": int(_fnum(d.get("cache_read_tokens"))),
            "cache_write_tokens": int(_fnum(d.get("cache_write_tokens"))),
            "reasoning_tokens": int(_fnum(d.get("reasoning_tokens"))),
            "estimated_cost_usd": _fnum(d.get("estimated_cost_usd")),
            "actual_cost_usd": _fnum(d.get("actual_cost_usd")),
            "cost_status": str(d.get("cost_status") or ""),
            "billing_provider": str(d.get("billing_provider") or ""),
            "api_call_count": int(_fnum(d.get("api_call_count"))),
        }
    except Exception as exc:
        logger.debug("tg-console: session_meta(%s, %s) failed: %s", profile, sid, exc)
        return {}
    finally:
        with contextlib.suppress(Exception):
            conn.close()


def history_rows(profile: str, sid: str, limit: int = 6) -> list[dict[str, Any]]:
    conn = _connect_ro(profile)
    if conn is None:
        return []
    try:
        rows = conn.execute(
            "SELECT role, substr(content, 1, 900) AS content, timestamp FROM messages "
            "WHERE session_id = ? AND role IN ('user', 'assistant') "
            "AND length(trim(COALESCE(content, ''))) > 0 "
            "AND COALESCE(active, 1) = 1 AND COALESCE(compacted, 0) = 0 "
            "ORDER BY id DESC LIMIT ?",
            (sid, max(1, int(limit))),
        ).fetchall()
        return [dict(r) for r in reversed(rows)]
    except Exception as exc:
        logger.debug("tg-console: history_rows failed: %s", exc)
        return []
    finally:
        with contextlib.suppress(Exception):
            conn.close()


def export_messages(profile: str, sid: str) -> list[dict[str, Any]]:
    conn = _connect_ro(profile)
    if conn is None:
        return []
    try:
        rows = conn.execute(
            "SELECT id, role, content, tool_calls, tool_call_id, tool_name, timestamp, reasoning "
            "FROM messages WHERE session_id = ? AND COALESCE(active, 1) = 1 AND COALESCE(compacted, 0) = 0 "
            "ORDER BY id ASC",
            (sid,),
        ).fetchall()
        if not rows:
            rows = conn.execute(
                "SELECT id, role, content, tool_calls, tool_call_id, tool_name, timestamp, reasoning "
                "FROM messages WHERE session_id = ? ORDER BY id ASC",
                (sid,),
            ).fetchall()
        return [dict(r) for r in rows]
    except Exception as exc:
        logger.debug("tg-console: export_messages failed: %s", exc)
        return []
    finally:
        with contextlib.suppress(Exception):
            conn.close()


def active_human_sessions(profile: str) -> list[str]:
    """Сессии профиля с активным (не terminal) ходом, НЕ являющимся kanban-задачей агента."""
    conn = _connect_ro(profile)
    if conn is None:
        return []
    try:
        rows = conn.execute(
            "SELECT target_session_id, payload_json FROM session_admissions WHERE status != 'terminal'"
        ).fetchall()
        out: set[str] = set()
        for r in rows:
            sid = str(r["target_session_id"] or "")
            if not sid:
                continue
            payload = str(r["payload_json"] or "")
            if "kanban_card_v1" in payload:
                continue
            out.add(sid)
        return sorted(out)
    except Exception as exc:
        logger.debug("tg-console: active_human_sessions(%s) failed: %s", profile, exc)
        return []
    finally:
        with contextlib.suppress(Exception):
            conn.close()


def profile_summary(profile: str, now: Optional[float] = None) -> tuple[int, float]:
    rows = session_rows(profile)
    if not rows:
        return 0, 0.0
    return len(rows), max(r["ts"] for r in rows)


# ────────────────────────── HTML-экспорт ──────────────────────────

_HTML_CSS = """
:root{color-scheme:dark}
body{margin:0;background:#0f1115;color:#e6e8eb;font:14px/1.55 'Segoe UI',Roboto,Arial,sans-serif}
.wrap{max-width:980px;margin:0 auto;padding:24px 18px 60px}
h1{font-size:20px;margin:0 0 6px}
.meta{color:#8b93a1;font-size:12.5px;margin-bottom:18px;word-break:break-word}
.msg{border:1px solid #232833;border-radius:12px;padding:12px 14px;margin:10px 0;background:#151922}
.msg.user{border-left:4px solid #4c8dff}
.msg.assistant{border-left:4px solid #35c26b}
.msg.tool{border-left:4px solid #d49b2a;background:#14171d}
.role{font-weight:600;font-size:12px;letter-spacing:.04em;text-transform:uppercase;color:#9aa3b2;margin-bottom:6px;display:flex;justify-content:space-between;gap:10px}
.role .t{font-weight:400;text-transform:none;letter-spacing:0;color:#6c7482}
.post{white-space:pre-wrap;word-break:break-word}
pre{white-space:pre-wrap;word-break:break-word;background:#0b0d11;border:1px solid #1d222b;border-radius:8px;padding:10px;margin:8px 0;overflow:auto;font:12.5px/1.45 Consolas,'Cascadia Mono',monospace}
details{margin:8px 0;border:1px solid #1d222b;border-radius:8px;padding:6px 10px;background:#0d1015}
summary{cursor:pointer;color:#9cc3ff;font-weight:600;font-size:13px;outline:none}
.call{border-left:3px solid #4a5568;padding-left:10px;margin:8px 0}
.call.err{border-left-color:#e05c5c}
.call.ok{border-left-color:#35c26b}
.call .name{color:#ffcc80;font-weight:600}
.tool-res{color:#b8c0cc}
.think{color:#98a2b3;font-style:italic;font-size:12.5px}
.small{font-size:12px;color:#8b93a1}
.stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(185px,1fr));gap:10px;margin:14px 0 18px}
.stat{background:#151922;border:1px solid #232833;border-radius:12px;padding:10px 12px}
.stat .k{font-size:10.5px;letter-spacing:.06em;text-transform:uppercase;color:#8b93a1}
.stat .v{font-size:17px;font-weight:700;margin:4px 0 2px;color:#eef1f5}
.stat .s{font-size:11.5px;color:#8b93a1;line-height:1.4}
"""


def _pretty_args(raw: Any) -> str:
    if raw is None:
        return ""
    if isinstance(raw, (dict, list)):
        with contextlib.suppress(Exception):
            return json.dumps(raw, ensure_ascii=False, indent=2)
    s = str(raw)
    with contextlib.suppress(Exception):
        return json.dumps(json.loads(s), ensure_ascii=False, indent=2)
    return s


def _pretty_result(raw: Any) -> str:
    if raw is None:
        return ""
    s = str(raw)
    with contextlib.suppress(Exception):
        obj = json.loads(s)
        if isinstance(obj, dict) and set(obj.keys()) >= {"output"}:
            out = obj.get("output")
            extra = {k: v for k, v in obj.items() if k != "output"}
            text = str(out) if out is not None else ""
            if extra:
                text += "\n" + json.dumps(extra, ensure_ascii=False, indent=2)
            return text
        return json.dumps(obj, ensure_ascii=False, indent=2)
    return s


def _parse_tool_calls(raw: Any) -> list[dict[str, Any]]:
    if not raw:
        return []
    try:
        calls = json.loads(raw) if isinstance(raw, str) else raw
    except Exception:
        return []
    out = []
    if isinstance(calls, list):
        for c in calls:
            if not isinstance(c, dict):
                continue
            fn = c.get("function") if isinstance(c.get("function"), dict) else {}
            out.append(
                {
                    "id": str(c.get("id") or c.get("call_id") or ""),
                    "name": str(fn.get("name") or c.get("name") or "tool"),
                    "args": fn.get("arguments") if fn else c.get("arguments"),
                }
            )
    return out


def _fmt_int(n: Any) -> str:
    try:
        return f"{int(n):,}".replace(",", " ")
    except (TypeError, ValueError):
        return "0"


def _fmt_money(v: Any) -> str:
    try:
        x = float(v or 0)
    except (TypeError, ValueError):
        x = 0.0
    if x <= 0:
        return "$0"
    if x >= 1:
        return f"${x:,.2f}"
    if x >= 0.01:
        return f"${x:.4f}"
    return f"${x:.6f}"


def _fmt_dur(seconds: float) -> str:
    try:
        s = int(max(0, round(float(seconds))))
    except (TypeError, ValueError):
        return "—"
    if s < 60:
        return f"{s} с"
    if s < 3600:
        return f"{s // 60} мин {s % 60:02d} с"
    return f"{s // 3600} ч {(s % 3600) // 60:02d} мин"


def _wait_stats(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Время ожидания ответа: от сообщения пользователя до последнего ответа агента в этом ходе."""
    waits: list[float] = []
    user_ts = 0.0
    last_asst = 0.0
    for r in rows:
        role = str(r.get("role") or "")
        ts = _fnum(r.get("timestamp"))
        if ts <= 0:
            continue
        if role == "user":
            if user_ts and last_asst >= user_ts:
                waits.append(last_asst - user_ts)
            user_ts = ts
            last_asst = 0.0
        elif role == "assistant" and user_ts:
            if ts >= user_ts:
                last_asst = ts
    if user_ts and last_asst >= user_ts:
        waits.append(last_asst - user_ts)
    waits = [w for w in waits if 0 <= w <= 4 * 3600]
    if not waits:
        return {"count": 0, "total": 0.0, "avg": 0.0, "max": 0.0}
    return {
        "count": len(waits),
        "total": sum(waits),
        "avg": sum(waits) / len(waits),
        "max": max(waits),
    }


def render_html(meta: dict[str, Any], rows: list[dict[str, Any]], kind: str = "full") -> str:
    """HTML-документ: kind='full' — весь диалог с вызовами, 'calls' — только вызовы."""
    esc = html.escape
    title = meta.get("title") or meta.get("id") or "диалог"
    out: list[str] = []
    out.append("<!doctype html><html lang='ru'><head><meta charset='utf-8'>")
    out.append("<meta name='viewport' content='width=device-width,initial-scale=1'>")
    out.append(f"<title>{esc(title)}</title><style>{_HTML_CSS}</style></head><body><div class='wrap'>")
    out.append(f"<h1>{esc(title)}</h1>")
    subtitle = "весь диалог + вызовы инструментов" if kind == "full" else "только вызовы инструментов"
    info = (
        f"профиль: {esc(str(meta.get('profile_name') or '-'))} · чат: {esc(str(meta.get('id') or '-'))} · "
        f"{esc(subtitle)}<br>"
        f"источник: {esc(str(meta.get('source') or '-'))} · модель: {esc(str(meta.get('model') or '-'))}<br>"
        f"рабочая папка: {esc(str(meta.get('cwd') or '-'))}<br>"
        f"экспорт: {datetime.now().strftime('%d.%m.%Y %H:%M:%S')}"
    )
    out.append(f"<div class='meta'>{info}</div>")

    # ── статистика чата ──
    in_tok = int(meta.get("input_tokens") or 0)
    out_tok = int(meta.get("output_tokens") or 0)
    cache_r = int(meta.get("cache_read_tokens") or 0)
    cache_w = int(meta.get("cache_write_tokens") or 0)
    reason = int(meta.get("reasoning_tokens") or 0)
    total_tok = in_tok + out_tok
    est_cost = float(meta.get("estimated_cost_usd") or 0.0)
    act_cost = float(meta.get("actual_cost_usd") or 0.0)
    cost = act_cost if act_cost > 0 else est_cost
    cost_kind = "фактическая" if act_cost > 0 else (str(meta.get("cost_status") or "оценка"))
    api_calls = int(meta.get("api_call_count") or 0)
    started = float(meta.get("started_at") or 0.0)
    last_activity = float(meta.get("ts") or 0.0)
    ended = float(meta.get("ended_at") or 0.0)
    waits = _wait_stats(rows)
    user_msgs = sum(1 for r in rows if str(r.get("role")) == "user")
    asst_msgs = sum(1 for r in rows if str(r.get("role")) == "assistant")
    if waited_total := waits.get("total"):
        wait_value = _fmt_dur(waited_total)
        wait_sub = (
            f"ответов: {waits['count']} · среднее {_fmt_dur(waits['avg'])} · "
            f"максимум {_fmt_dur(waits['max'])}"
        )
    else:
        wait_value, wait_sub = "—", "нет пар «вопрос → ответ»"
    if started:
        span_end = last_activity or ended
        duration = _fmt_dur(span_end - started) if span_end and span_end >= started else "—"
        span_text = (
            f"{datetime.fromtimestamp(started).strftime('%d.%m %H:%M')} → "
            f"{(datetime.fromtimestamp(span_end).strftime('%d.%m %H:%M') if span_end else '—')}"
        )
    else:
        duration, span_text = "—", "—"

    stats_html: list[str] = ["<div class='stats'>"]

    def stat(k: str, v: str, sub: str = "") -> None:
        stats_html.append(
            f"<div class='stat'><div class='k'>{esc(k)}</div><div class='v'>{esc(v)}</div>"
            + (f"<div class='s'>{esc(sub)}</div>" if sub else "")
            + "</div>"
        )

    stat("Потрачено", _fmt_money(cost), f"{cost_kind} · {str(meta.get('billing_provider') or '—')}" if cost > 0 else "нет данных о цене")
    stat(
        "Токены (всего)",
        _fmt_int(total_tok),
        f"вход {_fmt_int(in_tok)} · выход {_fmt_int(out_tok)}"
        + (f" · кэш чтение {_fmt_int(cache_r)}" if cache_r else "")
        + (f" · кэш запись {_fmt_int(cache_w)}" if cache_w else "")
        + (f" · рассуждения {_fmt_int(reason)}" if reason else ""),
    )
    stat("Время ожидания ответов", wait_value, wait_sub)
    stat("Длительность сессии", duration, span_text)
    stat(
        "Сообщений",
        _fmt_int(meta.get("message_count") or len(rows)),
        f"пользователь {user_msgs} · агент {asst_msgs}",
    )
    stat(
        "Вызовов инструментов",
        _fmt_int(meta.get("tool_call_count") or 0),
        f"API-вызовов модели: {api_calls}" if api_calls else "",
    )
    stat("Модель", str(meta.get("model") or "—"), f"профиль: {meta.get('profile_name') or '—'}")
    if started:
        stat(
            "Начало сессии",
            datetime.fromtimestamp(started).strftime("%d.%m.%y %H:%M"),
            f"последняя активность: {datetime.fromtimestamp(last_activity).strftime('%d.%m %H:%M')}" if last_activity else "",
        )
    stats_html.append("</div>")
    out.append("".join(stats_html))

    # tool results by call id
    results: dict[str, dict[str, Any]] = {}
    for r in rows:
        if r.get("role") == "tool":
            results[str(r.get("tool_call_id") or "")] = r
    rendered_tool_rows: set[int] = set()

    def tool_block(call: dict[str, Any], res_row: Optional[dict[str, Any]]) -> str:
        name = esc(str(call.get("name") or "tool"))
        args = _clip(_pretty_args(call.get("args")), 24000)
        res_text = ""
        ok = True
        if res_row is not None:
            raw = res_row.get("content")
            res_text = _clip(_pretty_result(raw), 24000)
            low = res_text.strip().lower()
            ok = not ('"is_error": true' in low or '"ok": false' in low or '"error": "' in low[:200])
        cls = "call ok" if ok and res_row is not None else "call"
        parts = [f"<div class='{cls}'>"]
        parts.append(f"<div><span class='name'>{name}</span>")
        if res_row is not None and res_row.get("timestamp"):
            parts.append(f" <span class='small'>· {esc(_short_time(res_row.get('timestamp')))}</span>")
        parts.append("</div>")
        if args:
            parts.append(f"<details><summary>Аргументы</summary><pre>{esc(args)}</pre></details>")
        if res_row is not None:
            parts.append(f"<details open><summary>Результат</summary><pre class='tool-res'>{esc(res_text)}</pre></details>")
        parts.append("</div>")
        return "".join(parts)

    for idx, r in enumerate(rows):
        role = str(r.get("role") or "")
        if role == "system":
            continue
        if role == "tool":
            tid = str(r.get("tool_call_id") or "")
            if idx in rendered_tool_rows or (tid and tid in results and results[tid] is not r):
                continue
            if kind == "full":
                txt = _clip(_pretty_result(r.get("content")), 24000)
                out.append(
                    f"<div class='msg tool'><div class='role'><span>tool · {esc(str(r.get('tool_name') or ''))}</span>"
                    f"<span class='t'>{esc(_short_time(r.get('timestamp')))}</span></div>"
                    f"<pre>{esc(txt)}</pre></div>"
                )
            continue
        text = _clip(_content_text(r.get("content")), 40000)
        ts = esc(_short_time(r.get("timestamp")))
        if role == "user":
            if not text.strip():
                continue
            if kind == "calls":
                text = _clip(text, 700)
            out.append(
                f"<div class='msg user'><div class='role'><span>Пользователь</span><span class='t'>{ts}</span></div>"
                f"<div class='post'>{esc(text)}</div></div>"
            )
            continue
        if role != "assistant":
            continue
        calls = _parse_tool_calls(r.get("tool_calls"))
        if kind == "calls":
            blocks = []
            for call in calls:
                res_row = results.get(call["id"])
                if res_row is not None:
                    rendered_tool_rows.add(id(res_row))
                blocks.append(tool_block(call, res_row))
            if not blocks and text.strip():
                continue
            body = "".join(blocks) or "<div class='small'>без вызовов</div>"
            head_text = ""
            if text.strip():
                head_text = f"<div class='post think'>{esc(_clip(text.strip(), 500))}</div>"
            out.append(
                f"<div class='msg assistant'><div class='role'><span>Агент</span><span class='t'>{ts}</span></div>"
                f"{head_text}{body}</div>"
            )
            continue
        # full
        body_parts = []
        reasoning = r.get("reasoning") or r.get("reasoning_content")
        if reasoning:
            body_parts.append(
                f"<details><summary>Рассуждение</summary><pre class='think'>{esc(_clip(str(reasoning), 8000))}</pre></details>"
            )
        if text.strip():
            body_parts.append(f"<div class='post'>{esc(text)}</div>")
        for call in calls:
            res_row = results.get(call["id"])
            if res_row is not None:
                rendered_tool_rows.add(id(res_row))
            body_parts.append(tool_block(call, res_row))
        if not body_parts:
            continue
        out.append(
            f"<div class='msg assistant'><div class='role'><span>Агент</span><span class='t'>{ts}</span></div>"
            + "".join(body_parts)
            + "</div>"
        )
    if not out:
        out.append("<div class='meta'>Нет сообщений для экспорта.</div>")
    out.append("</div></body></html>")
    return "".join(out)


def write_export(profile: str, sid: str, kind: str = "full") -> tuple[Path, str]:
    meta = session_meta(profile, sid) or {"id": sid, "profile_name": profile}
    rows = export_messages(profile, sid)
    doc = render_html(meta, rows, kind)
    title = meta.get("title") or sid[:8]
    slug = "".join(ch if ch.isalnum() or ch in "-_" else "_" for ch in title)[:40].strip("_") or sid[:8]
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    prefix = "calls" if kind == "calls" else "dialog"
    filename = f"{prefix}_{slug}_{stamp}.html"
    out_dir = _root() / "plugin-data" / "hermes-tg-console" / "exports"
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / filename
    path.write_text(doc, encoding="utf-8")
    return path, filename


# ────────────────────────── состояние (JSON) ──────────────────────────

class ConsoleState:
    def __init__(self) -> None:
        self.path = _root() / "plugin-data" / "hermes-tg-console" / "state.json"
        self._lock = asyncio.Lock()
        self.data: dict[str, Any] = {"chats": {}}
        self._load()

    def _load(self) -> None:
        try:
            if self.path.is_file():
                loaded = json.loads(self.path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict) and isinstance(loaded.get("chats"), dict):
                    self.data = loaded
        except Exception as exc:
            logger.warning("tg-console: cannot load state: %s", exc)
        self.data.setdefault("chats", {})
        self.data.setdefault("cards", {})
        self.data.setdefault("notify", {})

    def chat(self, key: str) -> dict[str, Any]:
        chats = self.data.setdefault("chats", {})
        ch = chats.setdefault(key, {})
        ch.setdefault("profile", None)
        ch.setdefault("target", None)
        ch.setdefault("tracked", [])
        ch.setdefault("menu", [])
        ch.setdefault("list_profile", None)
        ch.setdefault("list_sids", [])
        ch.setdefault("list_page", 0)
        return ch

    async def save(self) -> None:
        async with self._lock:
            try:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                tmp = self.path.with_name(self.path.name + ".tmp")
                tmp.write_text(json.dumps(self.data, ensure_ascii=False, indent=1), encoding="utf-8")
                os.replace(tmp, self.path)
            except Exception as exc:
                logger.warning("tg-console: cannot save state: %s", exc)


# ────────────────────────── RPC к gateway (профили) ──────────────────────────

async def _drain_events(client: Any) -> None:
    """Вычитывать очередь событий WS, чтобы она не переполнилась и не застопорила чтение ответов."""
    try:
        while True:
            item = await client.events.get()
            if isinstance(item, Exception):
                break
    except asyncio.CancelledError:
        raise
    except Exception:
        pass


class RpcPool:
    """По одному долгоживущему GatewayClient на профиль (как у Desktop/CLI)."""

    def __init__(self) -> None:
        self._conns: dict[str, dict[str, Any]] = {}

    async def _open(self, profile: str) -> dict[str, Any]:
        from gateway.run import _async_profile_runtime_scope
        from hermes_cli.gateway_client import connect_gateway

        home = profile_home(profile)
        if not home.is_dir():
            raise RuntimeError(f"профиль «{profile}» не найден")
        async with _async_profile_runtime_scope(home):
            cm = connect_gateway()
            client = await cm.__aenter__()
        drain = asyncio.create_task(_drain_events(client))
        return {"cm": cm, "client": client, "drain": drain, "lock": asyncio.Lock(), "subs": set()}

    async def _get(self, profile: str) -> dict[str, Any]:
        conn = self._conns.get(profile)
        if conn is not None and not conn["drain"].done():
            return conn
        if conn is not None:
            await self._drop(profile, conn)
        conn = await self._open(profile)
        self._conns[profile] = conn
        return conn

    async def _drop(self, profile: str, conn: dict[str, Any]) -> None:
        if self._conns.get(profile) is conn:
            self._conns.pop(profile, None)
        with contextlib.suppress(Exception):
            conn["drain"].cancel()
        with contextlib.suppress(Exception):
            await conn["cm"].__aexit__(None, None, None)

    async def rpc(self, profile: str, method: str, timeout: float = 60.0, **params: Any) -> dict[str, Any]:
        last_exc: Optional[BaseException] = None
        for attempt in (0, 1):
            conn: Optional[dict[str, Any]] = None
            try:
                conn = await self._get(profile)
                async with conn["lock"]:
                    result = await asyncio.wait_for(conn["client"].rpc(method, **params), timeout)
                if method == "session.resume" and params.get("session_id"):
                    conn.setdefault("subs", set()).add(str(params["session_id"]))
                return result if isinstance(result, dict) else {"result": result}
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                last_exc = exc
                if conn is not None:
                    await self._drop(profile, conn)
                if attempt == 0:
                    await asyncio.sleep(0.25)
        assert last_exc is not None
        raise last_exc

    async def subscribe(self, profile: str, sid: str) -> None:
        """Убедиться, что текущее WS-подключение профиля подписано на сессию.

        После разрыва/переподключения сокета подписка теряется; RPC вложений
        (image.attach_bytes / file.attach) и часть методов требуют «resume required».
        """
        sid = str(sid or "")
        if not sid:
            return
        conn = await self._get(profile)
        if sid in conn.setdefault("subs", set()):
            return
        try:
            await self.rpc(profile, "session.resume", session_id=sid, omit_messages=True, timeout=30.0)
        except Exception:
            await self.rpc(profile, "session.resume", session_id=sid, timeout=30.0)

    async def close_all(self) -> None:
        for profile in list(self._conns):
            conn = self._conns.pop(profile, None)
            if conn is not None:
                await self._drop(profile, conn)


def _rpc_error_text(exc: BaseException) -> str:
    text = str(exc) or type(exc).__name__
    return _clip(" ".join(text.split()), 400)


# ────────────────────────── live-view ──────────────────────────

@dataclass
class View:
    key: str
    chat_id: str
    thread_id: Optional[int]
    profile: str
    session_id: str
    running: bool = False
    replay_epoch: str = ""
    last_seq: int = 0
    current_adm: Optional[str] = None
    partial: dict[str, str] = field(default_factory=dict)
    tools: dict[str, list[str]] = field(default_factory=dict)
    closed: set[str] = field(default_factory=set)
    finals: list[tuple[str, str, dict[str, Any]]] = field(default_factory=list)
    replaying: bool = False
    need_resync: bool = False
    live_msg_id: Optional[str] = None
    live_rendered: str = ""
    last_edit: float = 0.0
    poll_task: Optional[asyncio.Task] = None
    stop_flag: bool = False
    snapshot_messages: list[dict[str, Any]] = field(default_factory=list)
    snapshot_prompts: list[dict[str, Any]] = field(default_factory=list)
    pending_events: list[dict[str, Any]] = field(default_factory=list)
    settled_events: list[str] = field(default_factory=list)
    queue_held: bool = False
    execution_generation: Any = None

    def meta(self) -> dict[str, Any]:
        if self.thread_id:
            return {"thread_id": str(self.thread_id)}
        return {}


@dataclass
class PromptCard:
    """Карточка вопроса (clarify) или запроса подтверждения (approval) в Telegram."""

    token: str
    profile: str
    session_id: str
    prompt_id: str
    execution_generation: Any
    kind: str  # approval | clarify
    command: str = ""
    description: str = ""
    question: str = ""
    choices: list[str] = field(default_factory=list)
    multi_select: bool = False
    timeout_s: float = 0.0
    chat_id: str = ""
    thread_id: Optional[int] = None
    message_id: Optional[str] = None
    start_ts: float = 0.0
    status: str = "open"  # open | answered | denied | skipped | timeout | closed
    timer: Optional[asyncio.Task] = None
    return_profile: str = ""
    return_session: str = ""

    def to_state(self) -> dict[str, Any]:
        return {
            "token": self.token, "profile": self.profile, "session_id": self.session_id,
            "prompt_id": self.prompt_id, "execution_generation": self.execution_generation,
            "kind": self.kind, "command": self.command, "description": self.description,
            "question": self.question, "choices": list(self.choices),
            "multi_select": self.multi_select, "timeout_s": self.timeout_s,
            "chat_id": self.chat_id, "thread_id": self.thread_id,
            "message_id": self.message_id, "start_ts": self.start_ts, "status": self.status,
            "return_profile": self.return_profile, "return_session": self.return_session,
        }


@dataclass
class Watcher:
    """Фоновое наблюдение за сессией (пользователь не открыл её в TG): ловит вопросы/запросы."""

    profile: str
    session_id: str
    replay_epoch: str = ""
    last_seq: int = 0
    execution_generation: Any = None
    task: Optional[asyncio.Task] = None
    stop_flag: bool = False
    started_ts: float = field(default_factory=time.time)


# ────────────────────────── Console ──────────────────────────

class Console:
    def __init__(self, adapter: Any) -> None:
        self.adapter = adapter
        self.state = ConsoleState()
        self.pool = RpcPool()
        self._views: dict[str, View] = {}
        self._lock = asyncio.Lock()
        self.cards: dict[str, PromptCard] = {}
        self._watchers: dict[tuple[str, str], Watcher] = {}
        self._bg_task: Optional[asyncio.Task] = None
        self._kanban_cache: dict[str, tuple[bool, float]] = {}
        self._load_cards()

    # ---- карточки из state.json ------------------------------------

    def _load_cards(self) -> None:
        raw = self.state.data.get("cards")
        if not isinstance(raw, dict):
            return
        now = time.time()
        keep: dict[str, Any] = {}
        for token, d in raw.items():
            if not isinstance(d, dict) or not d.get("profile") or not d.get("session_id"):
                continue
            try:
                card = PromptCard(
                    token=str(d.get("token") or token),
                    profile=str(d["profile"]),
                    session_id=str(d["session_id"]),
                    prompt_id=str(d.get("prompt_id") or ""),
                    execution_generation=d.get("execution_generation"),
                    kind=str(d.get("kind") or "approval"),
                    command=str(d.get("command") or ""),
                    description=str(d.get("description") or ""),
                    question=str(d.get("question") or ""),
                    choices=[str(c) for c in (d.get("choices") or [])],
                    multi_select=bool(d.get("multi_select")),
                    timeout_s=float(d.get("timeout_s") or 0.0),
                    chat_id=str(d.get("chat_id") or ""),
                    thread_id=(int(d["thread_id"]) if d.get("thread_id") is not None else None),
                    message_id=(str(d["message_id"]) if d.get("message_id") else None),
                    start_ts=float(d.get("start_ts") or now),
                    status=str(d.get("status") or "open"),
                    return_profile=str(d.get("return_profile") or ""),
                    return_session=str(d.get("return_session") or ""),
                )
            except Exception:
                continue
            if card.status != "open" and now - card.start_ts > CARD_KEEP_S:
                continue
            self.cards[card.token] = card
            keep[token] = card.to_state()
        self.state.data["cards"] = keep

    def _persist_card(self, card: PromptCard) -> None:
        cards = self.state.data.setdefault("cards", {})
        cards[card.token] = card.to_state()

    def _find_open_card(self, profile: str, session_id: str, prompt_id: str) -> Optional[PromptCard]:
        for card in self.cards.values():
            if card.profile == profile and card.session_id == session_id and card.prompt_id == prompt_id:
                return card
        return None

    def _open_cards_for_session(self, profile: str, session_id: str, kind: Optional[str] = None) -> list[PromptCard]:
        out = [
            c for c in self.cards.values()
            if c.profile == profile and c.session_id == session_id and c.status == "open"
            and (kind is None or c.kind == kind)
        ]
        out.sort(key=lambda c: c.start_ts)
        return out

    # ---- PTB wiring -------------------------------------------------

    def wire(self, native: Any) -> None:
        """Зарегистрировать PTB-хендлеры перед core-хендлерами (connect и hot-reload)."""
        try:
            from telegram.ext import CallbackQueryHandler, MessageHandler, filters
        except Exception:
            logger.exception("tg-console: PTB import failed")
            return
        handlers = getattr(native, "handlers", None)
        if not isinstance(handlers, dict):
            return

        def _has(cb: Any) -> bool:
            return any(getattr(h, "callback", None) == cb for hs in handlers.values() for h in hs)

        try:
            if not _has(self._ptb_command):
                native.add_handler(MessageHandler(filters.COMMAND, self._ptb_command))
            if not _has(self._ptb_text):
                native.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, self._ptb_text))
            if not _has(self._ptb_media):
                media_filter = (
                    filters.PHOTO | filters.VIDEO | filters.VIDEO_NOTE | filters.AUDIO
                    | filters.VOICE | filters.Document.ALL | filters.Sticker.ALL
                )
                native.add_handler(MessageHandler(media_filter, self._ptb_media))
            if not _has(self.on_callback):
                native.add_handler(CallbackQueryHandler(self.on_callback, pattern=r"^tg:"))
            logger.info("tg-console: PTB handlers wired")
        except Exception:
            logger.exception("tg-console: cannot register PTB handlers")
        if self._bg_task is None or self._bg_task.done():
            try:
                self._bg_task = asyncio.get_running_loop().create_task(self._background())
            except RuntimeError:
                self._bg_task = None

    # ---- helpers ----------------------------------------------------

    @staticmethod
    def key(chat_id: Any, thread_id: Any = None) -> str:
        return f"{chat_id}:{thread_id or ''}"

    @staticmethod
    def _tg_chat(chat_id: Any) -> Any:
        s = str(chat_id)
        return int(s) if s.lstrip("-").isdigit() else s

    def _bot(self) -> Any:
        return getattr(self.adapter, "_bot", None)

    async def _send_ui(
        self,
        key: str,
        chat_id: Any,
        thread_id: Any,
        text: str,
        kb: Any = None,
        *,
        menu: bool = False,
        tracked: bool = True,
        track_msg: bool = True,
    ) -> Optional[str]:
        bot = self._bot()
        if bot is None:
            logger.debug("tg-console: bot is None, cannot send")
            return None
        kwargs: dict[str, Any] = {
            "chat_id": self._tg_chat(chat_id),
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        if kb is not None:
            kwargs["reply_markup"] = kb
        if thread_id:
            kwargs["message_thread_id"] = int(thread_id)
        msg = None
        try:
            msg = await bot.send_message(**kwargs)
        except Exception as exc:
            if thread_id:
                kwargs.pop("message_thread_id", None)
                with contextlib.suppress(Exception):
                    msg = await bot.send_message(**kwargs)
            if msg is None:
                logger.warning("tg-console: send_ui failed: %s", _rpc_error_text(exc))
                return None
        mid = str(msg.message_id)
        if track_msg:
            ch = self.state.chat(key)
            if tracked:
                ch["tracked"].append(mid)
            if menu:
                ch["menu"].append(mid)
        return mid

    async def _delete_ids(self, chat_id: Any, ids: list[Any]) -> None:
        seen: set[str] = set()
        for mid in ids:
            s = str(mid)
            if not s or s in seen:
                continue
            seen.add(s)
            with contextlib.suppress(Exception):
                await self.adapter.delete_message(str(chat_id), s)

    async def _clear_menu(self, key: str, chat_id: Any) -> None:
        ch = self.state.chat(key)
        menu_ids = list(ch.get("menu") or [])
        if not menu_ids:
            return
        ch["menu"] = []
        menu_set = set(map(str, menu_ids))
        ch["tracked"] = [x for x in ch.get("tracked", []) if str(x) not in menu_set]
        await self._delete_ids(chat_id, menu_ids)

    async def _track(self, key: str, ids: list[Any]) -> None:
        ch = self.state.chat(key)
        for mid in ids:
            if mid is not None:
                ch["tracked"].append(str(mid))
        await self.state.save()

    def _is_connected(self, key: str) -> bool:
        return bool(self.state.chat(key).get("target"))

    def _target(self, key: str) -> Optional[dict[str, Any]]:
        t = self.state.chat(key).get("target")
        if isinstance(t, dict) and t.get("profile") and t.get("session_id"):
            return t
        return None

    # ---- keyboards / menus -----------------------------------------

    @staticmethod
    def _kb(rows: list[list[tuple[str, str]]]) -> Any:
        from telegram import InlineKeyboardButton, InlineKeyboardMarkup

        return InlineKeyboardMarkup(
            [[InlineKeyboardButton(text, callback_data=data) for text, data in row] for row in rows if row]
        )

    async def _show_agents(self, key: str, chat_id: Any, thread_id: Any, *, clear: bool = True) -> None:
        if clear:
            await self._clear_menu(key, chat_id)
        now = time.time()
        open_cards = sorted((c for c in self.cards.values() if c.status == "open"), key=lambda c: c.start_ts)
        pend_by_prof: dict[str, int] = {}
        for c in open_cards:
            pend_by_prof[c.profile] = pend_by_prof.get(c.profile, 0) + 1
        lines = ["👤 <b>Выберите агента</b>", "Нажмите на профиль — откроется список его чатов.", ""]
        rows: list[list[tuple[str, str]]] = []
        if open_cards:
            lines.append(f"❓ <b>Открытых вопросов/запросов: {len(open_cards)}</b>")
            for c in open_cards[:8]:
                what = "запрос подтверждения" if c.kind == "approval" else "вопрос"
                lines.append(
                    f"   • <b>{html.escape(c.profile)}</b> · «{html.escape(_clip(self._card_title(c), 40))}» — {what}"
                )
            lines.append("")
            for c in open_cards[:6]:
                label = f"➡️ {c.profile}: {_clip(self._card_title(c), 24)}"
                rows.append([(label, f"{CB_PREFIX}go:{c.token}")])
        agents = list_agents()
        line_buttons: list[tuple[str, str]] = []
        for agent in agents:
            count, last_ts = profile_summary(agent, now)
            desc = agent_description(agent)
            tail = (
                f"{count} {_plural(count, 'чат', 'чата', 'чатов')} · {age_label(last_ts, now)}"
                if count
                else "пусто"
            )
            if pend_by_prof.get(agent):
                tail += f" · ❓ {pend_by_prof[agent]}"
            suffix = f" — {html.escape(desc)}" if desc else ""
            lines.append(f"• <b>{html.escape(agent)}</b>{suffix} · <i>{html.escape(tail)}</i>")
            line_buttons.append((agent, f"{CB_PREFIX}l:{agent}:0"))
            if len(line_buttons) == 2:
                rows.append(line_buttons)
                line_buttons = []
        if line_buttons:
            rows.append(line_buttons)
        rows.append([("🔄 Обновить", f"{CB_PREFIX}menu")])
        await self._send_ui(key, chat_id, thread_id, "\n".join(lines), self._kb(rows), menu=True)
        await self.state.save()

    async def _show_chats(
        self, key: str, chat_id: Any, thread_id: Any, profile: str, page: int = 0, *, clear: bool = True
    ) -> None:
        if clear:
            await self._clear_menu(key, chat_id)
        if profile not in list_agents():
            await self._show_agents(key, chat_id, thread_id, clear=False)
            return
        now = time.time()
        all_rows = session_rows(profile)
        pages = max(1, (len(all_rows) + PAGE_SIZE - 1) // PAGE_SIZE)
        page = max(0, min(int(page), pages - 1))
        start = page * PAGE_SIZE
        page_rows = all_rows[start : start + PAGE_SIZE]
        ch = self.state.chat(key)
        ch["profile"] = profile
        ch["list_profile"] = profile
        ch["list_sids"] = [r["id"] for r in all_rows]
        ch["list_page"] = page

        prof_cards = sorted(
            (c for c in self.cards.values() if c.status == "open" and c.profile == profile),
            key=lambda c: c.start_ts,
        )
        pending_sids = {c.session_id for c in prof_cards}
        head = [
            f"💬 <b>{html.escape(profile)}</b> · чаты · всего {len(all_rows)}",
            f"страница {page + 1}/{pages} · обновлено {exact_time(now)}",
        ]
        if prof_cards:
            head.append(f"❓ <b>Открытых вопросов/запросов: {len(prof_cards)}</b>")
            for c in prof_cards[:5]:
                what = "запрос подтверждения" if c.kind == "approval" else "вопрос"
                head.append(
                    f"   • «{html.escape(_clip(self._card_title(c), 40))}» — {what}"
                )
        head.append("")
        if not all_rows:
            head.append("Чатов пока нет. Создайте новый в этом агенте.")
        for i, r in enumerate(page_rows):
            num = start + i + 1
            line = (
                f"<b>{num}. {html.escape(_clip(r['title'], 64))}</b>\n"
                f"   🕒 {html.escape(age_label(r['ts'], now))} · {r['message_count']} сообщ. · "
                f"{r['tool_call_count']} вызовов"
            )
            if r.get("source"):
                line += f" · <i>{html.escape(r['source'])}</i>"
                if str(r.get("source")) == "kanban":
                    line += " · 🧩 kanban"
            if r["id"] in pending_sids:
                line += " · <b>❓ есть вопрос</b>"
            head.append(line)
        text = _clip("\n".join(head), TEXT_LIMIT)

        btn_rows: list[list[tuple[str, str]]] = []
        for c in prof_cards[:5]:
            label = f"➡️ К вопросу: {_clip(self._card_title(c), 26)}"
            btn_rows.append([(label, f"{CB_PREFIX}go:{c.token}")])
        for i, r in enumerate(page_rows):
            gidx = start + i
            label = f"{start + i + 1}. {_clip(r['title'], 30)}"
            btn_rows.append([(label, f"{CB_PREFIX}o:{gidx}")])
        nav: list[tuple[str, str]] = []
        if page > 0:
            nav.append(("◀ Назад", f"{CB_PREFIX}l:{profile}:{page - 1}"))
        nav.append(("👤 Агенты", f"{CB_PREFIX}menu"))
        nav.append(("🔄", f"{CB_PREFIX}l:{profile}:{page}"))
        if page + 1 < pages:
            nav.append(("Вперёд ▶", f"{CB_PREFIX}l:{profile}:{page + 1}"))
        btn_rows.append(nav)
        btn_rows.append([("➕ Новый чат", f"{CB_PREFIX}new:{profile}")])
        await self._send_ui(key, chat_id, thread_id, text, self._kb(btn_rows), menu=True)
        await self.state.save()

    def _header_text(self, view: View, meta: dict[str, Any], snap_running: Optional[bool] = None) -> str:
        running = view.running if snap_running is None else snap_running
        dot = "🟢 идёт ответ" if running else "⚪ простаивает"
        lines = [
            f"<b>{html.escape(view.profile)}</b> · {dot}",
            f"💬 <b>{html.escape(_clip(meta.get('title') or 'Чат', 90))}</b>",
            f"🆔 <code>{html.escape(view.session_id)}</code>",
            f"📊 {meta.get('message_count', 0)} сообщ. · {meta.get('tool_call_count', 0)} вызовов · "
            f"источник: {html.escape(str(meta.get('source') or '—'))}",
        ]
        if meta.get("model"):
            lines.append(f"🧠 {html.escape(str(meta['model']))}")
        if meta.get("cwd"):
            lines.append(f"📁 <code>{html.escape(_clip(str(meta['cwd']), 120))}</code>")
        if meta.get("ts"):
            lines.append(f"🕒 активность: {html.escape(age_label(meta['ts']))}")
        k_info = kanban_info_cached(view.profile, view.session_id)
        if k_info:
            lines.append(
                f"🧩 Kanban-задача <code>{html.escape(str(k_info.get('task_id') or ''))}</code> · "
                f"доска {html.escape(str(k_info.get('board') or 'default'))} · "
                f"статус {html.escape(str(k_info.get('status') or '?'))}"
            )
        lines.append("")
        if k_info:
            lines.append(
                "🧩 Kanban-режим: каждое сообщение создаёт карточку-продолжение на доске "
                "(воркер запускается диспетчером), а не пишется в старый транскрипт. /cancel — выйти."
            )
        else:
            lines.append("Пишите сообщения или прикрепляйте файлы — они уйдут в этот чат. /cancel — выйти.")
        return "\n".join(lines)

    def _target_kb(self) -> Any:
        return self._kb(
            [
                [("🔄 Обновить", f"{CB_PREFIX}ref"), ("📜 HTML", f"{CB_PREFIX}html")],
                [("🧾 Вызовы", f"{CB_PREFIX}calls"), ("📥 История", f"{CB_PREFIX}hist")],
                [("⏹ Стоп", f"{CB_PREFIX}stop"), ("✖️ Выйти", f"{CB_PREFIX}cancel")],
            ]
        )

    def _history_text(self, profile: str, sid: str, meta: dict[str, Any]) -> str:
        rows = history_rows(profile, sid, limit=6)
        if not rows:
            return "📜 История пуста."
        head = f"📜 <b>История</b> · последние {len(rows)} из {meta.get('message_count', len(rows))}"
        blocks: list[str] = []
        for r in rows:
            who = "👤" if str(r.get("role")) == "user" else "🤖"
            txt = _clip(_content_text(r.get("content")).strip(), 480)
            if not txt:
                continue
            blocks.append(f"{who} <i>{html.escape(_short_time(r.get('timestamp')))}</i>\n{html.escape(txt)}")
        while blocks and len(head) + sum(len(b) + 2 for b in blocks) > TEXT_LIMIT:
            blocks.pop(0)
        return head + "\n\n" + "\n\n".join(blocks)

    async def _announce_target(self, view: View, *, clear_menu: bool = True) -> None:
        key, chat_id, thread_id = view.key, view.chat_id, view.thread_id
        if clear_menu:
            await self._clear_menu(key, chat_id)
        meta = session_meta(view.profile, view.session_id) or {
            "id": view.session_id,
            "title": "Новый чат",
            "profile_name": view.profile,
            "message_count": 0,
            "tool_call_count": 0,
        }
        card_id = await self._send_ui(
            key, chat_id, thread_id, self._header_text(view, meta), self._target_kb(), menu=True, tracked=False
        )
        ch = self.state.chat(key)
        if card_id:
            ch["tracked"].append(card_id)
        hist_id = await self._send_ui(
            key, chat_id, thread_id, self._history_text(view.profile, view.session_id, meta), None, tracked=False
        )
        if hist_id:
            ch["tracked"].append(hist_id)
        # показать внизу открытые вопросы/запросы этого чата интерактивными карточками
        await self._show_pending_cards(view)
        await self.state.save()
        # карточка и история активного чата — «меню»: при навигации/обновлении заменяются,
        # при /cancel удаляются вместе со всеми tracked-сообщениями
        ch["menu"] = [x for x in (card_id, hist_id) if x]

    # ---- views lifecycle -------------------------------------------

    async def _connection_meta(self, view: View) -> None:
        snap = await self.pool.rpc(view.profile, "session.resume", session_id=view.session_id)
        view.replay_epoch = str(snap.get("replay_epoch") or snap.get("epoch") or "")
        view.running = bool(snap.get("running"))
        view.queue_held = bool(snap.get("queue_held"))
        view.execution_generation = snap.get("execution_generation")
        view.snapshot_messages = snap.get("messages") or []
        candidates: list[dict[str, Any]] = []
        for key_name in ("prompts", "open_requests"):
            for p in snap.get(key_name) or []:
                if isinstance(p, dict) and p.get("kind") in ("approval", "clarify"):
                    candidates.append(p)
        view.snapshot_prompts = candidates
        # стартовая подписка на кольцо событий: восстанавливаем текущий поток, если он в кольце
        await self._replay_from_zero(view)

    async def _register_snapshot_prompts(self, view: View) -> None:
        for p in list(view.snapshot_prompts):
            await self._notify_prompt(
                view.profile, view.session_id, p,
                chat_id=view.chat_id, thread_id=view.thread_id,
                generation=view.execution_generation,
            )
        view.snapshot_prompts = []

    async def _replay_from_zero(self, view: View) -> None:
        try:
            ev = await self.pool.rpc(
                view.profile,
                "session.events.since",
                session_id=view.session_id,
                last_seen=0,
                replay_epoch=view.replay_epoch,
            )
        except Exception:
            view.last_seq = 0
            return
        epoch = str(ev.get("replay_epoch") or ev.get("epoch") or "")
        if epoch:
            view.replay_epoch = epoch
        latest = int(ev.get("latest_seq") or 0)
        view.replaying = True
        try:
            view.partial.clear()
            view.tools.clear()
            view.closed.clear()
            if not ev.get("truncated"):
                for e in ev.get("events") or []:
                    self._apply_event(view, e)
            else:
                view.partial.clear()
                view.tools.clear()
        finally:
            view.replaying = False
        view.last_seq = latest
        if not view.running:
            view.partial.clear()
            view.tools.clear()
            view.current_adm = None
            view.finals.clear()

    async def _resync_view(self, view: View) -> None:
        try:
            snap = await self.pool.rpc(view.profile, "session.resume", session_id=view.session_id)
            view.replay_epoch = str(snap.get("replay_epoch") or snap.get("epoch") or view.replay_epoch)
            view.running = bool(snap.get("running"))
            view.snapshot_messages = snap.get("messages") or []
        except Exception as exc:
            logger.debug("tg-console: resync resume failed: %s", _rpc_error_text(exc))
        await self._replay_from_zero(view)
        view.need_resync = False

    async def _ensure_view(
        self,
        key: str,
        chat_id: Any,
        thread_id: Any,
        profile: str,
        sid: str,
        *,
        announce: bool = False,
    ) -> View:
        async with self._lock:
            existing = self._views.get(key)
            if existing and existing.profile == profile and existing.session_id == sid:
                existing.chat_id = str(chat_id)
                existing.thread_id = int(thread_id) if thread_id else None
                with contextlib.suppress(Exception):
                    await self.pool.subscribe(profile, sid)
                if existing.poll_task is None or existing.poll_task.done():
                    existing.stop_flag = False
                    existing.poll_task = asyncio.create_task(self._poll(existing))
                view = existing
            else:
                if existing is not None:
                    await self._stop_view(existing)
                view = View(
                    key=key,
                    chat_id=str(chat_id),
                    thread_id=int(thread_id) if thread_id else None,
                    profile=profile,
                    session_id=sid,
                )
                await self._connection_meta(view)
                self._views[key] = view
                view.poll_task = asyncio.create_task(self._poll(view))
        if announce:
            await self._announce_target(view)
            # после announce: если уже идёт ответ, показать живой пузырь немедленно
            await self._render(view, force=True)
        await self._register_snapshot_prompts(view)
        return view

    async def _stop_view(self, view: View) -> None:
        view.stop_flag = True
        task = view.poll_task
        if task is not None and not task.done():
            # даём циклу опроса выйти самому (после текущего шага), чтобы не оборвать
            # adapter.send/edit на середине и не оставить «осиротевшее» сообщение бота
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=4.0)
            except asyncio.TimeoutError:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
            except (asyncio.CancelledError, Exception):
                pass
        view.poll_task = None
        if self._views.get(view.key) is view:
            self._views.pop(view.key, None)

    async def _bind_target(
        self,
        key: str,
        chat_id: Any,
        thread_id: Any,
        profile: str,
        sid: str,
        *,
        announce: bool = True,
    ) -> Optional[View]:
        try:
            view = await self._ensure_view(key, chat_id, thread_id, profile, sid, announce=False)
        except Exception as exc:
            logger.warning("tg-console: cannot resume %s/%s: %s", profile, sid, _rpc_error_text(exc))
            await self._send_ui(key, chat_id, thread_id, f"❌ Не удалось открыть чат: {html.escape(_rpc_error_text(exc))}")
            return None
        ch = self.state.chat(key)
        ch["target"] = {"profile": profile, "session_id": sid}
        ch["profile"] = profile
        await self.state.save()
        if announce:
            await self._announce_target(view)
            await self._render(view, force=True)
        return view

    # ---- event processing ------------------------------------------

    def _apply_event(self, view: View, ev: dict[str, Any]) -> None:
        if not isinstance(ev, dict):
            return
        kind = str(ev.get("type") or "")
        payload = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
        adm = str(ev.get("admission_id") or payload.get("admission_id") or view.current_adm or "?")
        if kind in ("message.delta",):
            txt = payload.get("text") or payload.get("delta") or payload.get("content") or ""
            if isinstance(txt, str) and txt:
                view.partial[adm] = (view.partial.get(adm, "") + txt)[-80000:]
                view.current_adm = adm
                view.closed.discard(adm)
        elif kind == "tool.start":
            name = str(payload.get("tool_name") or payload.get("name") or "tool")
            args = payload.get("args") if isinstance(payload.get("args"), dict) else {}
            preview = ""
            for v in args.values():
                if isinstance(v, str) and v.strip():
                    preview = _clip(" ".join(v.split()), 70)
                    break
            line = f"🔧 {name}" + (f": {preview}" if preview else "")
            view.tools.setdefault(adm, []).append(line)
            view.current_adm = adm
            view.closed.discard(adm)
        elif kind == "tool.complete":
            if payload.get("is_error"):
                view.tools.setdefault(adm, []).append("⚠️ инструмент завершился с ошибкой")
        elif kind == "message.complete":
            final = str(payload.get("text") or payload.get("content") or "")
            view.closed.add(adm)
            view.partial.pop(adm, None)
            view.tools.pop(adm, None)
            if view.current_adm == adm:
                view.current_adm = None
            if not view.replaying:
                view.finals.append((adm, final, payload))
        elif kind in ("approval.request", "clarify.request"):
            if not view.replaying:
                payload = dict(payload)
                payload.setdefault("kind", "approval" if kind.startswith("approval") else "clarify")
                if ev.get("admission_id") and not payload.get("_admission_id"):
                    payload["_admission_id"] = ev.get("admission_id")
                view.pending_events.append(payload)
        elif kind in ("approval.settled", "clarify.settled"):
            pid = str(payload.get("prompt_id") or "")
            if pid and not view.replaying:
                view.settled_events.append(pid)
        elif kind in ("session.replay_gap",):
            view.need_resync = True

    # ---- вопросы (clarify) и запросы подтверждения (approval) --------

    async def _remember_chat(self, chat_id: Any, thread_id: Any = None) -> None:
        if not chat_id:
            return
        nt = self.state.data.setdefault("notify", {})
        want = {"chat_id": str(chat_id), "thread_id": int(thread_id) if thread_id else None}
        if nt.get("chat_id") == want["chat_id"] and (nt.get("thread_id") or None) == want["thread_id"]:
            return
        self.state.data["notify"] = want
        await self.state.save()

    def _notify_target(self) -> tuple[str, Optional[int]]:
        nt = self.state.data.get("notify") or {}
        if nt.get("chat_id"):
            t = nt.get("thread_id")
            return str(nt["chat_id"]), (int(t) if t else None)
        # fallback: последняя Telegram-сессия профиля default (ЛС пользователя с ботом)
        try:
            conn = _connect_ro("default")
            if conn is not None:
                try:
                    row = conn.execute(
                        "SELECT chat_id, thread_id FROM sessions WHERE source = 'telegram' AND chat_id IS NOT NULL "
                        "ORDER BY COALESCE(CAST(started_at AS REAL), 0) DESC LIMIT 1"
                    ).fetchone()
                finally:
                    conn.close()
                if row and row["chat_id"]:
                    t = row["thread_id"]
                    self.state.data["notify"] = {
                        "chat_id": str(row["chat_id"]),
                        "thread_id": int(t) if t else None,
                    }
                    return str(row["chat_id"]), (int(t) if t else None)
        except Exception:
            pass
        return "", None

    def _admission_is_kanban(self, profile: str, admission_id: str) -> bool:
        now = time.time()
        cached = self._kanban_cache.get(admission_id)
        if cached and now - cached[1] < 30:
            return cached[0]
        result = False
        conn = _connect_ro(profile)
        if conn is not None:
            try:
                row = conn.execute(
                    "SELECT payload_json FROM session_admissions WHERE admission_id = ? LIMIT 1", (admission_id,)
                ).fetchone()
                if row is not None:
                    result = "kanban_card_v1" in str(row["payload_json"] or "")
            except Exception:
                pass
            finally:
                with contextlib.suppress(Exception):
                    conn.close()
        self._kanban_cache[admission_id] = (result, now)
        return result

    def _session_active_is_kanban(self, profile: str, sid: str) -> bool:
        conn = _connect_ro(profile)
        if conn is None:
            return False
        try:
            rows = conn.execute(
                "SELECT payload_json FROM session_admissions WHERE target_session_id = ? AND status != 'terminal'",
                (sid,),
            ).fetchall()
            payloads = [str(r["payload_json"] or "") for r in rows]
            return bool(payloads) and all("kanban_card_v1" in p for p in payloads)
        except Exception:
            return False
        finally:
            with contextlib.suppress(Exception):
                conn.close()

    def _token(self) -> str:
        while True:
            tok = uuid.uuid4().hex[:8]
            if tok not in self.cards:
                return tok

    def _card_title(self, card: PromptCard) -> str:
        meta = session_meta(card.profile, card.session_id)
        return str(meta.get("title") or card.session_id[:14])

    @staticmethod
    def _window(start: float, end: float) -> str:
        try:
            a = datetime.fromtimestamp(start)
            b = datetime.fromtimestamp(end)
            if a.date() == b.date():
                return f"{a.strftime('%H:%M')}–{b.strftime('%H:%M')}"
            return f"{a.strftime('%d.%m %H:%M')}–{b.strftime('%d.%m %H:%M')}"
        except Exception:
            return "--:--"

    def _card_text(self, card: PromptCard) -> str:
        esc = html.escape
        title = esc(_clip(self._card_title(card), 70))
        head = "🔔 <b>Запрос подтверждения</b>" if card.kind == "approval" else "❓ <b>Вопрос от агента</b>"
        lines = [
            f"{head} · <b>{esc(card.profile)}</b>",
            f"💬 {title} · <code>{esc(card.session_id[:14])}…</code>",
        ]
        if card.kind == "approval":
            if card.command:
                lines.append(f"🛡 <code>{esc(_clip(card.command, 800))}</code>")
            if card.description:
                lines.append(esc(_clip(card.description, 400)))
            lines.append(
                f"⏳ Жду ответа до {esc(_clock(card.start_ts + APPROVAL_TIMEOUT_S))} "
                f"({int(APPROVAL_TIMEOUT_S // 60)} мин); если ответа не будет — отклоню автоматически."
            )
        else:
            lines.append(f"<b>{esc(_clip(card.question or '(без текста)', 900))}</b>")
            if card.timeout_s:
                lines.append(f"⏱ Ожидание до {esc(_clock(card.start_ts + card.timeout_s))}.")
            if card.choices:
                lines.append(
                    "<i>Нажмите вариант кнопкой — или «Показать / перейти» и напишите свой ответ в чат: "
                    "текст сообщения станет ответом на вопрос.</i>"
                )
            else:
                lines.append(
                    "<i>Нажмите «Показать / перейти» и напишите ответ в чат — текст сообщения станет ответом.</i>"
                )
        return _clip("\n".join(lines), TEXT_LIMIT)

    def _card_kb(self, card: PromptCard) -> Any:
        rows: list[list[tuple[str, str]]] = []
        if card.kind == "approval":
            row: list[tuple[str, str]] = []
            for c in (card.choices or ["once", "deny"]):
                row.append((CMD_CHOICES.get(str(c), str(c)), f"{CB_PREFIX}apc:{card.token}:{c}"))
                if len(row) == 2:
                    rows.append(row)
                    row = []
            if row:
                rows.append(row)
        else:
            row = []
            for i, ch in enumerate(card.choices):
                row.append((_clip(str(ch), 40), f"{CB_PREFIX}ans:{card.token}:{i}"))
                if len(row) == 2:
                    rows.append(row)
                    row = []
            if row:
                rows.append(row)
            if card.choices:
                rows.append([("⏭ Пропустить вопрос", f"{CB_PREFIX}ans:{card.token}:skip")])
        rows.append([("👁 Показать / перейти", f"{CB_PREFIX}go:{card.token}")])
        return self._kb(rows)

    def _short_card_text(self, card: PromptCard) -> str:
        """Короткое уведомление, когда у пользователя открыт ДРУГОЙ чат."""
        esc = html.escape
        title = esc(_clip(self._card_title(card), 60))
        if card.kind == "approval":
            head = "🔔 <b>Запрос подтверждения</b>"
            what = "запрос подтверждения"
            tail = f"<code>{esc(_clip(card.command or '', 200))}</code>" if card.command else ""
        else:
            head = "❓ <b>Вопрос от агента</b>"
            what = "вопрос"
            tail = f"<i>{esc(_clip(card.question or '', 200))}</i>" if card.question else ""
        lines = [
            f"{head} · <b>{esc(card.profile)}</b>",
            f"💬 В чате «{title}» есть {what}.",
        ]
        if tail:
            lines.append(tail)
        lines.append("<i>Вы открыли другой чат. Нажмите «Перейти к вопросу» — после ответа вернусь обратно.</i>")
        return _clip("\n".join(lines), TEXT_LIMIT)

    def _short_card_kb(self, card: PromptCard) -> Any:
        return self._kb([[("➡️ Перейти к вопросу", f"{CB_PREFIX}go:{card.token}")]])

    async def _show_pending_cards(self, view: View) -> None:
        """Показать в открытом чате свежие интерактивные карточки его открытых вопросов
        (переносит карточку/короткое уведомление вниз, в текущее представление чата)."""
        cards = self._open_cards_for_session(view.profile, view.session_id)
        for card in cards:
            old_chat = str(card.chat_id or "")
            old_thread = card.thread_id
            if card.message_id:
                with contextlib.suppress(Exception):
                    await self.adapter.delete_message(old_chat or str(view.chat_id), str(card.message_id))
            card.chat_id = str(view.chat_id)
            card.thread_id = view.thread_id
            mid = await self._send_ui(
                view.key, view.chat_id, view.thread_id, self._card_text(card), self._card_kb(card), tracked=False
            )
            card.message_id = mid
            self._persist_card(card)
            await self.state.save()
            logger.info(
                "tg-console: prompt card shown in chat kind=%s profile=%s session=%s prompt=%s",
                card.kind, card.profile, view.session_id[:14], card.prompt_id,
            )
        _ = (old_chat, old_thread) if cards else None

    async def _edit_card_ui(self, card: PromptCard, text: str, kb: Any = None) -> None:
        bot = self._bot()
        if bot is None or not card.message_id or not card.chat_id:
            return
        try:
            from telegram import InlineKeyboardMarkup

            await bot.edit_message_text(
                chat_id=self._tg_chat(card.chat_id),
                message_id=int(card.message_id),
                text=_clip(text, 4000),
                parse_mode="HTML",
                disable_web_page_preview=True,
                reply_markup=(kb if kb is not None else InlineKeyboardMarkup([])),
            )
        except Exception as exc:
            logger.debug("tg-console: card edit failed: %s", _rpc_error_text(exc))

    def _cancel_card_timer(self, card: PromptCard) -> None:
        timer = card.timer
        card.timer = None
        if timer is not None and not timer.done():
            try:
                current = asyncio.current_task()
            except Exception:
                current = None
            if timer is not current:
                timer.cancel()

    async def _notify_prompt(
        self,
        profile: str,
        sid: str,
        payload: dict[str, Any],
        *,
        chat_id: Any = None,
        thread_id: Any = None,
        generation: Any = None,
    ) -> Optional[PromptCard]:
        """Создать карточку вопроса/запроса и отправить уведомление в Telegram (одна на prompt_id)."""
        kind = str(payload.get("kind") or "approval")
        if kind not in ("approval", "clarify"):
            return None
        pid = str(payload.get("prompt_id") or payload.get("request_id") or "")
        if not pid:
            return None
        existing = self._find_open_card(profile, sid, pid)
        if existing is not None:
            return existing
        if any(c.profile == profile and c.session_id == sid and c.prompt_id == pid for c in self.cards.values()):
            return None  # уже уведомляли и карточка закрыта
        adm_id = str(payload.get("_admission_id") or "")
        if adm_id and self._admission_is_kanban(profile, adm_id):
            logger.debug("tg-console: skip kanban prompt %s/%s", profile, pid)
            return None
        if not adm_id:
            with contextlib.suppress(Exception):
                if self._session_active_is_kanban(profile, sid):
                    logger.debug("tg-console: skip kanban-active prompt %s/%s", profile, pid)
                    return None
        if not chat_id:
            chat_id, thread_id = self._notify_target()
            if not chat_id:
                logger.warning("tg-console: нет Telegram-чата для уведомления о вопросе")
                return None
        gen = payload.get("execution_generation")
        if gen is None:
            gen = generation
        try:
            timeout_s = float(payload.get("timeout_s") or 0) if kind == "clarify" else float(APPROVAL_TIMEOUT_S)
        except (TypeError, ValueError):
            timeout_s = float(APPROVAL_TIMEOUT_S)
        card = PromptCard(
            token=self._token(),
            profile=profile,
            session_id=sid,
            prompt_id=pid,
            execution_generation=gen,
            kind=kind,
            command=str(payload.get("command") or ""),
            description=str(payload.get("description") or ""),
            question=str(payload.get("question") or payload.get("prompt") or ""),
            choices=[str(c) for c in (payload.get("choices") or [])],
            multi_select=bool(payload.get("multi_select")),
            timeout_s=timeout_s,
            chat_id=str(chat_id),
            thread_id=(int(thread_id) if thread_id else None),
            start_ts=time.time(),
        )
        self.cards[card.token] = card
        key = self.key(chat_id, thread_id)
        bound_view = None
        for v in self._views.values():
            if str(v.chat_id) == str(chat_id) and (v.thread_id or None) == (int(thread_id) if thread_id else None):
                bound_view = v
                break
        short_notice = bound_view is not None and bound_view.session_id != sid
        text = self._short_card_text(card) if short_notice else self._card_text(card)
        kb = self._short_card_kb(card) if short_notice else self._card_kb(card)
        mid = await self._send_ui(key, chat_id, thread_id, text, kb, tracked=False)
        card.message_id = mid
        self._persist_card(card)
        await self.state.save()
        if kind == "approval":
            card.timer = asyncio.create_task(self._approval_timeout(card, float(APPROVAL_TIMEOUT_S)))
        logger.info(
            "tg-console: prompt card sent kind=%s profile=%s session=%s prompt=%s short=%s",
            kind, profile, sid[:14], pid, short_notice,
        )
        return card

    async def _resolve_card(self, card: PromptCard, *, choice: Optional[str] = None, answer: Optional[str] = None) -> tuple[bool, str]:
        await self.pool.subscribe(card.profile, card.session_id)
        if card.kind == "approval":
            res = await self.pool.rpc(
                card.profile, "approval.respond", timeout=15.0,
                session_id=card.session_id,
                execution_generation=card.execution_generation,
                prompt_id=card.prompt_id,
                choice=str(choice or "deny"),
            )
        else:
            res = await self.pool.rpc(
                card.profile, "clarify.respond", timeout=15.0,
                session_id=card.session_id,
                execution_generation=card.execution_generation,
                prompt_id=card.prompt_id,
                answer=str(answer or ""),
            )
        status = str((res or {}).get("status") or "")
        return status in ("resolved", "already_resolved"), (status or ("resolved" if res else "unknown"))

    async def _answer_cards(self, card: PromptCard, *, choice: Optional[str] = None, answer: Optional[str] = None) -> tuple[bool, str]:
        """Ответить на карточку (кнопка/текст), переписать её результат."""
        if card.status != "open":
            return True, "already_resolved"
        esc = html.escape
        title = esc(_clip(self._card_title(card), 70))
        try:
            ok, status = await self._resolve_card(card, choice=choice, answer=answer)
        except Exception as exc:
            return False, _rpc_error_text(exc)
        self._cancel_card_timer(card)
        if card.kind == "clarify":
            if answer is None or str(answer) == "":
                card.status = "skipped"
                lines = ["⏭ <b>Вопрос пропущен</b>"]
            else:
                card.status = "answered"
                lines = ["✅ <b>Ответ отправлен агенту</b>"]
            lines.append(f"🗂 {esc(card.profile)} · {title}")
            if card.question:
                lines.append(f"❓ {esc(_clip(card.question, 300))}")
            if answer:
                lines.append(f"💬 <b>{esc(_clip(str(answer), 500))}</b>")
        else:
            card.status = "denied" if str(choice) == "deny" else "answered"
            lines = ["❌ <b>Отклонено</b>" if card.status == "denied" else "✅ <b>Разрешено</b>"]
            lines.append(f"🗂 {esc(card.profile)} · {title}")
            lines.append(f"Выбор: <b>{esc(CMD_CHOICES.get(str(choice), str(choice)))}</b>")
            if card.command:
                lines.append(f"<code>{esc(_clip(card.command, 300))}</code>")
        if not ok and status == "already_resolved":
            lines.insert(1, "<i>Запрос уже был закрыт.</i>")
        self._persist_card(card)
        await self._edit_card_ui(card, "\n".join(lines), None)
        await self.state.save()
        await self._maybe_return_after(card)
        return ok, status

    async def _maybe_return_after(self, card: PromptCard) -> None:
        """Если пользователь пришёл к вопросу кнопкой «Перейти» из другого чата —
        после ответа вернуть его в прежний открытый чат."""
        rp, rs = card.return_profile, card.return_session
        if not rp or not rs:
            return
        card.return_profile = ""
        card.return_session = ""
        self._persist_card(card)
        await self.state.save()
        key = self.key(card.chat_id, card.thread_id)
        cur = self._target(key)
        if not cur or str(cur.get("profile")) != card.profile or str(cur.get("session_id")) != card.session_id:
            return  # пользователь уже вручную перешёл в другой чат
        try:
            meta = session_meta(rp, rs) or {}
            title = meta.get("title") or rs[:12]
            await self._send_ui(
                key, card.chat_id, card.thread_id,
                f"↩️ Возвращаюсь в чат «{html.escape(_clip(str(title), 70))}» ({html.escape(rp)})",
                tracked=False,
            )
            await self._bind_target(key, card.chat_id, card.thread_id, rp, rs, announce=True)
        except Exception:
            logger.debug("tg-console: auto-return failed", exc_info=True)

    async def _approval_timeout(self, card: PromptCard, delay: float) -> None:
        try:
            if delay > 0:
                await asyncio.sleep(delay)
        except asyncio.CancelledError:
            return
        if card.status != "open":
            return
        start, end = card.start_ts, time.time()
        ok = False
        try:
            ok, _status = await self._resolve_card(card, choice="deny")
        except Exception as exc:
            logger.warning(
                "tg-console: auto-deny %s/%s failed: %s", card.profile, card.prompt_id, _rpc_error_text(exc)
            )
        card.timer = None
        card.status = "timeout"
        esc = html.escape
        title = esc(_clip(self._card_title(card), 70))
        lines = [
            "⏱ <b>Запрос на подтверждение остался без ответа</b>",
            f"🗂 {esc(card.profile)} · {title}",
            f"🕒 Ждал ответа {esc(self._window(start, end))} ({int(APPROVAL_TIMEOUT_S // 60)} мин)",
            "❌ Автоматически отклонён — агент продолжает работу.",
        ]
        if card.command:
            lines.append(f"<code>{esc(_clip(card.command, 300))}</code>")
        self._persist_card(card)
        await self._edit_card_ui(card, "\n".join(lines), None)
        await self.state.save()
        logger.info("tg-console: approval %s/%s auto-denied by timeout ok=%s", card.profile, card.prompt_id, ok)

    async def _handle_settled(self, profile: str, sid: str, pid: str) -> None:
        card: Optional[PromptCard] = None
        for c in self.cards.values():
            if c.profile == profile and c.session_id == sid and c.prompt_id == pid:
                card = c
                break
        if card is None or card.status != "open":
            return
        self._cancel_card_timer(card)
        end = time.time()
        elapsed = end - card.start_ts
        limit = float(card.timeout_s or (APPROVAL_TIMEOUT_S if card.kind == "approval" else 0))
        timed_out = bool(limit > 0 and elapsed >= limit - 45)
        esc = html.escape
        title = esc(_clip(self._card_title(card), 70))
        lines: list[str]
        if timed_out:
            card.status = "timeout"
            if card.kind == "approval":
                lines = [
                    "⏱ <b>Запрос на подтверждение остался без ответа</b>",
                    f"🗂 {esc(card.profile)} · {title}",
                    f"🕒 Ждал ответа {esc(self._window(card.start_ts, end))} и был отклонён автоматически.",
                    "▶️ Агент продолжает работу.",
                ]
                if card.command:
                    lines.append(f"<code>{esc(_clip(card.command, 300))}</code>")
            else:
                lines = [
                    "⏱ <b>Вопрос остался без ответа</b>",
                    f"🗂 {esc(card.profile)} · {title}",
                    f"🕒 Ждал ответа {esc(self._window(card.start_ts, end))} и закрыт автоматически.",
                    "▶️ Агент продолжает работу.",
                ]
                if card.question:
                    lines.append(f"❓ {esc(_clip(card.question, 300))}")
        else:
            card.status = "closed"
            lines = [
                "ℹ️ <b>Запрос закрыт</b>" if card.kind == "approval" else "ℹ️ <b>Вопрос закрыт</b>",
                f"🗂 {esc(card.profile)} · {title}",
                "Ответ дан в другом клиенте или запрос отменён.",
            ]
        self._persist_card(card)
        await self._edit_card_ui(card, "\n".join(lines), None)
        await self.state.save()

    # ---- фоновое наблюдение за активными сессиями -------------------

    def _spawn(self, coro: Any) -> asyncio.Task:
        async def runner() -> None:
            try:
                await coro
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("tg-console: background prompt task failed")

        return asyncio.create_task(runner())

    async def _background(self) -> None:
        logger.info("tg-console: background watcher started")
        try:
            await self._restore_cards()
        except Exception:
            logger.exception("tg-console: restore cards failed")
        while True:
            try:
                await self._scan_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.debug("tg-console: scan failed", exc_info=True)
            await asyncio.sleep(APPROVAL_POLL_S)

    async def _restore_cards(self) -> None:
        now = time.time()
        for token, card in list(self.cards.items()):
            if card.status == "open" and card.kind == "approval" and card.timer is None:
                remaining = card.start_ts + APPROVAL_TIMEOUT_S - now
                card.timer = asyncio.create_task(self._approval_timeout(card, max(0.0, remaining)))
            if card.status != "open" and now - card.start_ts > CARD_KEEP_S:
                self.cards.pop(token, None)
        self.state.data["cards"] = {t: c.to_state() for t, c in self.cards.items()}
        await self.state.save()

    async def _scan_once(self) -> None:
        if self._bot() is None:
            return
        desired: set[tuple[str, str]] = set()
        for profile in list_agents():
            for sid in active_human_sessions(profile):
                desired.add((profile, sid))
        for card in self.cards.values():
            if card.status == "open":
                desired.add((card.profile, card.session_id))
        bound = {(v.profile, v.session_id) for v in self._views.values()}
        for pair in list(self._watchers):
            if pair not in desired or pair in bound:
                w = self._watchers.pop(pair)
                await self._stop_watcher(w)
        for profile, sid in list(desired):
            if (profile, sid) in bound or (profile, sid) in self._watchers:
                continue
            w = Watcher(profile=profile, session_id=sid)
            self._watchers[(profile, sid)] = w
            w.task = asyncio.create_task(self._watch_loop(w))
            logger.info("tg-console: watcher started for %s/%s", profile, sid[:16])

    async def _stop_watcher(self, w: Watcher) -> None:
        w.stop_flag = True
        task = w.task
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        logger.debug("tg-console: watcher stopped for %s/%s", w.profile, w.session_id[:16])

    async def _watch_attach(self, w: Watcher) -> None:
        snap = await self.pool.rpc(w.profile, "session.resume", session_id=w.session_id)
        w.replay_epoch = str(snap.get("replay_epoch") or snap.get("epoch") or "")
        w.execution_generation = snap.get("execution_generation")
        prompts: list[dict[str, Any]] = []
        for key_name in ("prompts", "open_requests"):
            for p in snap.get(key_name) or []:
                if isinstance(p, dict) and p.get("kind") in ("approval", "clarify"):
                    prompts.append(p)
        for payload in prompts:
            await self._notify_prompt(
                w.profile, w.session_id, payload, generation=w.execution_generation
            )
        try:
            ev = await self.pool.rpc(
                w.profile, "session.events.since",
                session_id=w.session_id, last_seen=0, replay_epoch=w.replay_epoch,
            )
            epoch = str(ev.get("replay_epoch") or ev.get("epoch") or "")
            if epoch:
                w.replay_epoch = epoch
            w.last_seq = int(ev.get("latest_seq") or 0)
        except Exception:
            w.last_seq = int(snap.get("last_sequence") or 0)

    def _apply_watch_event(self, w: Watcher, ev: dict[str, Any]) -> None:
        if not isinstance(ev, dict):
            return
        kind = str(ev.get("type") or "")
        payload = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
        if kind in ("approval.request", "clarify.request"):
            pl = dict(payload)
            pl.setdefault("kind", "approval" if kind.startswith("approval") else "clarify")
            if ev.get("admission_id") and not pl.get("_admission_id"):
                pl["_admission_id"] = ev.get("admission_id")
            self._spawn(self._notify_prompt(
                w.profile, w.session_id, pl, generation=w.execution_generation
            ))
        elif kind in ("approval.settled", "clarify.settled"):
            pid = str(payload.get("prompt_id") or "")
            if pid:
                self._spawn(self._handle_settled(w.profile, w.session_id, pid))

    async def _watch_poll(self, w: Watcher) -> None:
        res = await self.pool.rpc(
            w.profile, "session.events.since",
            session_id=w.session_id, last_seen=w.last_seq, replay_epoch=w.replay_epoch,
        )
        epoch = str(res.get("replay_epoch") or res.get("epoch") or "")
        if w.replay_epoch and epoch and epoch != w.replay_epoch:
            w.replay_epoch = epoch
            await self._watch_attach(w)
            return
        events = res.get("events") or []
        if res.get("truncated") and not events:
            w.last_seq = int(res.get("latest_seq") or 0)
            await self._watch_attach(w)
            return
        for e in events:
            self._apply_watch_event(w, e)
        if events:
            w.last_seq = max(w.last_seq, int(events[-1].get("seq") or 0), int(res.get("latest_seq") or 0))
        elif res.get("latest_seq"):
            w.last_seq = max(w.last_seq, int(res.get("latest_seq") or 0))

    async def _watch_loop(self, w: Watcher) -> None:
        try:
            await self._watch_attach(w)
            while not w.stop_flag:
                await asyncio.sleep(1.5)
                if w.stop_flag:
                    break
                try:
                    await self._watch_poll(w)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.debug(
                        "tg-console: watch poll error %s/%s: %s", w.profile, w.session_id[:12], _rpc_error_text(exc)
                    )
        except asyncio.CancelledError:
            pass
        except Exception:
            logger.debug("tg-console: watcher failed %s/%s", w.profile, w.session_id[:12], exc_info=True)

    def _live_text(self, view: View) -> str:
        adm = view.current_adm
        if adm is None:
            for a in reversed(list(view.partial)):
                if a not in view.closed and view.partial.get(a):
                    adm = a
                    break
        partial = view.partial.get(adm or "", "") if adm else ""
        tools = view.tools.get(adm or "", []) if adm else []
        parts: list[str] = []
        if tools:
            parts.append("\n".join(tools[-3:]))
        if partial.strip():
            parts.append(partial)
        if not parts and view.running:
            parts.append("⏳ ответ идёт…")
        return "\n\n".join(parts)

    async def _deliver_final(self, view: View, adm: str, text: str, payload: dict[str, Any]) -> None:
        note = ""
        status = str(payload.get("status") or "")
        if status == "interrupted":
            note = "⏹ Ход прерван"
        failure = payload.get("failure_reason")
        if failure and failure != "none":
            note = (note + " · " if note else "") + f"⚠️ {failure}"
        display = (text or "").strip()
        if not display:
            display = note or "(ответ без текста)"
        elif note:
            display = f"{display}\n\n— {note}"
        tracked_ids: list[str] = []
        if view.live_msg_id:
            res = await self.adapter.edit_message(
                view.chat_id, view.live_msg_id, display, finalize=True, metadata=view.meta()
            )
            if res is not None and res.success:
                raw = res.raw_response if isinstance(res.raw_response, dict) else {}
                for mid in raw.get("message_ids") or []:
                    tracked_ids.append(str(mid))
                if res.message_id:
                    tracked_ids.append(str(res.message_id))
            else:
                with contextlib.suppress(Exception):
                    await self.adapter.delete_message(view.chat_id, view.live_msg_id)
                res2 = await self.adapter.send(view.chat_id, display, metadata=view.meta())
                if res2 is not None and res2.success:
                    raw = res2.raw_response if isinstance(res2.raw_response, dict) else {}
                    for mid in raw.get("message_ids") or []:
                        tracked_ids.append(str(mid))
                    if res2.message_id:
                        tracked_ids.append(str(res2.message_id))
            # пузырь заменяем новым (если finalize вернул continuation ids)
            view.live_msg_id = None
            view.live_rendered = ""
            view.last_edit = 0.0
        else:
            res = await self.adapter.send(view.chat_id, display, metadata=view.meta())
            if res is not None and res.success:
                raw = res.raw_response if isinstance(res.raw_response, dict) else {}
                for mid in raw.get("message_ids") or []:
                    tracked_ids.append(str(mid))
                if res.message_id:
                    tracked_ids.append(str(res.message_id))
        if tracked_ids:
            await self._track(view.key, tracked_ids)

    async def _render(self, view: View, *, force: bool = False) -> None:
        # отложенные prompt-события (вопросы/подтверждения) и их закрытие
        for payload in list(view.pending_events):
            with contextlib.suppress(Exception):
                await self._notify_prompt(
                    view.profile, view.session_id, payload,
                    chat_id=view.chat_id, thread_id=view.thread_id,
                    generation=view.execution_generation,
                )
        view.pending_events = []
        for pid in list(view.settled_events):
            with contextlib.suppress(Exception):
                await self._handle_settled(view.profile, view.session_id, pid)
        view.settled_events = []

        while view.finals:
            adm, text, payload = view.finals.pop(0)
            try:
                await self._deliver_final(view, adm, text, payload)
            except Exception:
                logger.exception("tg-console: final delivery failed")

        text = self._live_text(view)
        now = time.monotonic()
        if text:
            if view.live_msg_id is None:
                res = await self.adapter.send(view.chat_id, text, metadata=view.meta())
                if res is not None and res.success and res.message_id:
                    view.live_msg_id = str(res.message_id)
                    view.live_rendered = text
                    view.last_edit = now
                    ids = [str(res.message_id)]
                    raw = res.raw_response if isinstance(res.raw_response, dict) else {}
                    if raw.get("message_ids"):
                        ids = [str(x) for x in raw["message_ids"]]
                        view.live_msg_id = ids[0]
                    await self._track(view.key, ids)
            elif text != view.live_rendered and (force or now - view.last_edit >= EDIT_MIN_INTERVAL):
                res = await self.adapter.edit_message(
                    view.chat_id, view.live_msg_id, text, finalize=False, metadata=view.meta()
                )
                if res is not None and res.success:
                    view.live_rendered = text
                    view.last_edit = now
                    raw = res.raw_response if isinstance(res.raw_response, dict) else {}
                    if raw.get("message_ids") and raw["message_ids"]:
                        # перестроились на новую пачку сообщений — запомним id
                        await self._track(view.key, [str(x) for x in raw["message_ids"]])
                        view.live_msg_id = str(raw["message_ids"][0])

    async def _poll_once(self, view: View) -> None:
        if view.replay_epoch and view.need_resync:
            await self._resync_view(view)
            await self._render(view)
            return
        res = await self.pool.rpc(
            view.profile,
            "session.events.since",
            session_id=view.session_id,
            last_seen=view.last_seq,
            replay_epoch=view.replay_epoch,
        )
        epoch = str(res.get("replay_epoch") or res.get("epoch") or "")
        if view.replay_epoch and epoch and epoch != view.replay_epoch:
            # поток событий сессии начался заново (эвикция кольца/рестарт) — пересобираем вид
            view.replay_epoch = epoch
            view.partial.clear()
            view.tools.clear()
            view.closed.clear()
            view.current_adm = None
            view.live_msg_id = None
            view.live_rendered = ""
            await self._resync_view(view)
            await self._render(view, force=True)
            return
        if epoch and not view.replay_epoch:
            view.replay_epoch = epoch
        latest = int(res.get("latest_seq") or 0)
        events = res.get("events") or []
        if res.get("truncated") and not events:
            # кольцо не содержит событий между нашим last_seq и новыми — перечитываем снимок
            view.last_seq = latest
            await self._resync_view(view)
            await self._render(view, force=True)
            return
        for e in events:
            self._apply_event(view, e)
        if events:
            last_event = events[-1]
            view.last_seq = max(view.last_seq, int(last_event.get("seq") or last_event.get("seq") or 0), latest)
        else:
            view.last_seq = max(view.last_seq, latest)
        # если есть свежие события/финалы — обновляем состояние running по фактам
        if any(e.get("type") == "message.complete" for e in events):
            # ход завершился; следующий ход (очередь/внешний зритель) снова поднимет running по delta/tool.start
            view.running = False
        elif any(e.get("type") in ("message.delta", "tool.start") for e in events):
            view.running = True
        await self._render(view)

    async def _poll(self, view: View) -> None:
        logger.debug("tg-console: poll started for %s", view.session_id[:16])
        try:
            while not view.stop_flag:
                try:
                    await self._poll_once(view)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.debug("tg-console: poll error: %s", _rpc_error_text(exc))
                await asyncio.sleep(POLL_INTERVAL_RUNNING if view.running else POLL_INTERVAL_IDLE)
        except asyncio.CancelledError:
            pass
        finally:
            logger.debug("tg-console: poll stopped for %s", view.session_id[:16])

    # ---- outbound prompt -------------------------------------------

    async def _submit(self, view: View, text: str) -> dict[str, Any]:
        await self.pool.subscribe(view.profile, view.session_id)
        return await self.pool.rpc(
            view.profile,
            "prompt.submit",
            session_id=view.session_id,
            input_id=uuid.uuid4().hex,
            text=text,
            timeout=60.0,
        )

    async def _download(self, msg: Any, file_obj: Any) -> bytes:
        tg_file = await file_obj.get_file()
        raw = await tg_file.download_as_bytearray()
        return bytes(raw)

    async def _stage_attachments(self, view: View, msg: Any) -> tuple[list[str], list[str]]:
        """Скачать вложения из сообщения Telegram и прикрепить их к сессии через RPC.

        Возвращает (строки для промпта, человекочитаемые имена).
        """
        lines: list[str] = []
        names: list[str] = []
        esc = html.escape
        await self.pool.subscribe(view.profile, view.session_id)
        if msg.photo:
            size = msg.photo[-1]
            if getattr(size, "file_size", None) and size.file_size > MAX_ATTACH_BYTES:
                raise RuntimeError("фото больше 20 МБ")
            data = await self._download(msg, size)
            res = await self.pool.rpc(
                view.profile,
                "image.attach_bytes",
                session_id=view.session_id,
                content_base64=base64.b64encode(data).decode("ascii"),
                filename=f"tg_photo_{int(time.time())}.jpg",
                timeout=120.0,
            )
            line = str(res.get("text") or res.get("remainder") or "").strip()
            lines.append(line or "[User attached image]")
            names.append("фото")
        elif msg.document:
            doc = msg.document
            fname = str(getattr(doc, "file_name", "") or f"file_{int(time.time())}")
            if getattr(doc, "file_size", None) and doc.file_size > MAX_ATTACH_BYTES:
                raise RuntimeError("файл больше 20 МБ")
            data = await self._download(msg, doc)
            b64 = base64.b64encode(data).decode("ascii")
            mime = str(getattr(doc, "mime_type", "") or "application/octet-stream")
            if fname.lower().endswith(".pdf"):
                try:
                    res = await self.pool.rpc(
                        view.profile,
                        "pdf.attach",
                        session_id=view.session_id,
                        content_base64=b64,
                        filename=fname,
                        timeout=180.0,
                    )
                    line = str(res.get("text") or "").strip()
                    if line:
                        lines.append(line)
                    else:
                        lines.append(f"[User attached PDF: {fname}]")
                    names.append(fname)
                    return lines, names
                except Exception as exc:
                    logger.debug("tg-console: pdf.attach failed, fallback to file.attach: %s", _rpc_error_text(exc))
            res = await self.pool.rpc(
                view.profile,
                "file.attach",
                session_id=view.session_id,
                data_url=f"data:{mime};base64,{b64}",
                name=fname,
                timeout=120.0,
            )
            ref = str(res.get("ref_text") or "").strip()
            if not ref and res.get("ref_path"):
                ref = f"@file:{res['ref_path']}"
            if not ref:
                raise RuntimeError("file.attach не вернул ссылку на файл")
            lines.append(ref)
            names.append(fname)
        else:
            media_obj = None
            kind_label = "медиа"
            fname = f"media_{int(time.time())}"
            ext = ""
            if msg.voice:
                media_obj = msg.voice
                kind_label = "голосовое"
                fname = f"voice_{int(time.time())}.ogg"
                ext = ".ogg"
            elif msg.audio:
                media_obj = msg.audio
                kind_label = "аудио"
                fname = str(getattr(msg.audio, "file_name", "") or f"audio_{int(time.time())}.mp3")
                ext = Path(fname).suffix.lower() or ".mp3"
            elif msg.video:
                media_obj = msg.video
                kind_label = "видео"
                fname = str(getattr(msg.video, "file_name", "") or f"video_{int(time.time())}.mp4")
                ext = Path(fname).suffix.lower() or ".mp4"
            elif getattr(msg, "video_note", None):
                media_obj = msg.video_note
                kind_label = "видеокружок"
                fname = f"video_note_{int(time.time())}.mp4"
                ext = ".mp4"
            if media_obj is None:
                raise RuntimeError("этот тип вложения пока не поддерживается")
            if getattr(media_obj, "file_size", None) and media_obj.file_size > MAX_ATTACH_BYTES:
                raise RuntimeError("медиа больше 20 МБ")
            data = await self._download(msg, media_obj)
            b64 = base64.b64encode(data).decode("ascii")
            staged = False
            try:
                res = await self.pool.rpc(
                    view.profile,
                    "media.attach_bytes",
                    session_id=view.session_id,
                    content_base64=b64,
                    filename=fname,
                    ext=ext,
                    timeout=120.0,
                )
                name = str(res.get("name") or fname)
                lines.append(f"[User attached {kind_label}: {name}]")
                names.append(name)
                staged = True
            except Exception as exc:
                logger.debug("tg-console: media.attach_bytes failed (%s), fallback file.attach", _rpc_error_text(exc))
            if not staged:
                res = await self.pool.rpc(
                    view.profile,
                    "file.attach",
                    session_id=view.session_id,
                    data_url=f"data:application/octet-stream;base64,{b64}",
                    name=fname,
                    timeout=120.0,
                )
                ref = str(res.get("ref_text") or "").strip()
                if not ref:
                    raise RuntimeError("не удалось прикрепить файл")
                lines.append(ref)
                names.append(fname)
        _ = esc
        return lines, names

    async def _handle_prompt_message(
        self, msg: Any, key: str, text: str, *, media: bool = False
    ) -> None:
        chat_id = str(msg.chat_id)
        thread_id = getattr(msg, "message_thread_id", None)
        target = self._target(key)
        if not target:
            return
        profile, sid = str(target["profile"]), str(target["session_id"])
        kinfo = kanban_info_cached(profile, sid)
        if kinfo:
            await self._kanban_followup(
                key, chat_id, thread_id, profile, sid, kinfo, text or "", media=media
            )
            return
        try:
            view = await self._ensure_view(key, chat_id, thread_id, profile, sid)
        except Exception as exc:
            await self._send_ui(
                key, chat_id, thread_id, f"❌ Сессия недоступна: {html.escape(_rpc_error_text(exc))}"
            )
            # сбросить цель, чтобы не залипать
            ch = self.state.chat(key)
            ch["target"] = None
            await self.state.save()
            return
        lines: list[str] = []
        if not media and (text or "").strip():
            # если агент ждёт ответа на clarify — обычное сообщение пользователя становится ответом
            open_clar = self._open_cards_for_session(view.profile, view.session_id, "clarify")
            if open_clar:
                ok, status = await self._answer_cards(open_clar[0], answer=(text or "").strip())
                if not ok and status != "already_resolved":
                    await self._send_ui(
                        key, chat_id, thread_id,
                        f"❌ Не удалось ответить на вопрос: {html.escape(status)}", tracked=False,
                    )
                return
        if media:
            try:
                lines, _names = await self._stage_attachments(view, msg)
            except Exception as exc:
                await self._send_ui(
                    key, chat_id, thread_id, f"❌ Не удалось прикрепить файл: {html.escape(_rpc_error_text(exc))}"
                )
                return
        caption = (text or "").strip()
        parts = []
        if caption:
            parts.append(caption)
        if lines:
            parts.extend(lines)
        prompt = "\n".join(p for p in parts if p).strip()
        if not prompt and not media:
            return
        if not prompt:
            prompt = "[Пользователь прислал вложение]"
        try:
            receipt = await self._submit(view, prompt)
        except Exception as exc:
            await self._send_ui(
                key, chat_id, thread_id, f"❌ Не удалось отправить сообщение: {html.escape(_rpc_error_text(exc))}"
            )
            return
        if isinstance(receipt, dict) and (receipt.get("queued") or receipt.get("status") == "queued"):
            pos = receipt.get("queue_position") or receipt.get("position")
            tail = f" (место в очереди: {pos})" if pos else ""
            await self._send_ui(
                key, chat_id, thread_id, f"⏳ Сообщение в очереди{tail} — ждёт завершения текущего хода."
            )
        view.running = True
        await self._render(view, force=True)

    async def _kanban_followup(
        self,
        key: str,
        chat_id: str,
        thread_id: Any,
        profile: str,
        sid: str,
        kinfo: dict[str, Any],
        text: str,
        *,
        media: bool,
    ) -> None:
        """Сообщение в kanban-чате: создать карточку-продолжение (через kanban), а не писать в транскрипт."""
        board = str(kinfo.get("board") or "default")
        parent = str(kinfo.get("task_id") or "")
        if media:
            await self._send_ui(
                key, chat_id, thread_id,
                "🧩 <b>Kanban-режим</b>: вложения в карточку не передаются. "
                "Отправьте задачу текстом (или прикрепите файл в обычном local-чате).",
                tracked=False,
            )
            return
        caption = (text or "").strip()
        if not caption:
            await self._send_ui(
                key, chat_id, thread_id,
                "🧩 Kanban-режим: напишите задачу текстом — она станет карточкой-продолжением на доске.",
                tracked=False,
            )
            return
        try:
            created = await kanban_create_followup(kinfo, caption, source_sid=sid)
        except Exception as exc:
            await self._send_ui(
                key, chat_id, thread_id,
                f"❌ Не удалось создать карточку kanban: {html.escape(str(exc))}",
                tracked=False,
            )
            return
        tid = str(created.get("id") or "")
        status = str(created.get("status") or "ready")
        assignee = str(created.get("assignee") or kinfo.get("assignee") or profile)
        orig_title = str(kinfo.get("title") or "").strip()
        lines = [
            "🧩 <b>Карточка-продолжение создана</b>",
            f"🆔 <code>{html.escape(tid)}</code> · статус: {html.escape(status)}",
            f"📋 Доска: {html.escape(board)} · агент: {html.escape(assignee)}",
            f"↩️ Родитель: <code>{html.escape(parent)}</code> — {html.escape(_clip(orig_title, 70))}",
            "",
            "Сообщение ушло в kanban-задачу (не в транскрипт). Диспетчер запустит воркера "
            "(каждые ~60 с); результат появится в новой kanban-сессии агента — её видно в /chats.",
        ]
        await self._send_ui(key, chat_id, thread_id, "\n".join(lines), tracked=False)
        logger.info(
            "tg-console: kanban followup created board=%s parent=%s task=%s profile=%s",
            board, parent, tid, profile,
        )

    # ---- commands ---------------------------------------------------

    async def _reply(self, msg: Any, key: str, text: str, *, delete_cmd: bool = False) -> None:
        chat_id = str(msg.chat_id)
        thread_id = getattr(msg, "message_thread_id", None)
        if delete_cmd:
            with contextlib.suppress(Exception):
                await self.adapter.delete_message(chat_id, str(msg.message_id))
            with contextlib.suppress(Exception):
                await self._bot().delete_message(chat_id=self._tg_chat(chat_id), message_id=int(msg.message_id))
        await self._send_ui(key, chat_id, thread_id, text, tracked=False)

    async def _custom_delete_command(self, msg: Any) -> None:
        """Удалить команду пользователя (в ЛС бот может удалять входящие сообщения)."""
        bot = self._bot()
        if bot is None:
            return
        with contextlib.suppress(Exception):
            await bot.delete_message(chat_id=self._tg_chat(msg.chat_id), message_id=int(msg.message_id))

    async def leave_current(
        self,
        key: str,
        chat_id: Any,
        thread_id: Any,
        *,
        cmd_msg: Any = None,
        send_menu: bool = True,
    ) -> None:
        if cmd_msg is not None:
            await self._custom_delete_command(cmd_msg)
        view = self._views.get(key)
        if view is not None:
            await self._stop_view(view)
        ch = self.state.chat(key)
        ch["target"] = None
        ids = list(dict.fromkeys([*ch.get("tracked", []), *ch.get("menu", [])]))
        ch["tracked"] = []
        ch["menu"] = []
        await self._delete_ids(chat_id, ids)
        await self.state.save()
        if send_menu:
            await self._show_agents(key, chat_id, thread_id, clear=False)

    async def _send_export(self, view: View, kind: str) -> None:
        meta = session_meta(view.profile, view.session_id)
        path, filename = await asyncio.to_thread(write_export, view.profile, view.session_id, kind)
        caption = f"{'🧾 Вызовы' if kind == 'calls' else '📜 Диалог'} · {view.profile} · {_clip(meta.get('title') or '', 80)}"
        res = await self.adapter.send_document(
            view.chat_id, str(path), caption=caption, file_name=filename, metadata=view.meta()
        )
        if res is not None and res.success:
            ids = []
            raw = res.raw_response if isinstance(res.raw_response, dict) else {}
            for mid in raw.get("message_ids") or []:
                ids.append(str(mid))
            if res.message_id:
                ids.append(str(res.message_id))
            if ids:
                await self._track(view.key, ids)
        else:
            err = getattr(res, "error", None) or "unknown"
            await self._send_ui(view.key, view.chat_id, view.thread_id, f"❌ Не удалось отправить файл: {html.escape(str(err))}")

    HELP_TEXT = (
        "🧭 <b>Telegram-консоль Hermes</b>\n"
        "/agents — выбрать агента (профиль)\n"
        "/chats — список чатов текущего агента\n"
        "/q — перейти к открытому вопросу (если их несколько — покажет список)\n"
        "/new — новый чат в текущем агенте\n"
        "/cancel — выйти из подключённого чата и очистить сообщения\n"
        "/html — прислать HTML-файл всего диалога\n"
        "/calls — прислать HTML только с вызовами инструментов\n"
        "/refresh — обновить карточку чата и историю\n"
        "/stop — прервать текущий ход в подключённом чате\n"
        "/approve, /deny — ответить на запрос подтверждения команды\n"
        "Кнопки под карточкой чата делают то же самое.\n"
        "В подключённом чате просто пишите текст или присылайте фото/файлы — они уйдут агенту."
    )

    async def _ptb_command(self, update: Any, context: Any) -> None:
        adapter = self.adapter
        msg = adapter._effective_update_message(update)
        if not msg or not msg.text:
            return
        if not adapter._is_user_authorized_from_message(msg):
            await adapter._handle_command(update, context)
            return
        await self._remember_chat(msg.chat_id, getattr(msg, "message_thread_id", None))
        key = self.key(msg.chat_id, getattr(msg, "message_thread_id", None))
        connected = self._is_connected(key)
        raw = msg.text.strip()
        if not raw.startswith("/"):
            await adapter._handle_command(update, context)
            return
        head, _, args = raw.partition(" ")
        cmd = head[1:].split("@")[0].lower()
        args = args.strip()
        try:
            handled = await self._handle_console_command(msg, key, cmd, args, connected)
        except Exception as exc:
            logger.exception("tg-console: command /%s failed", cmd)
            await self._send_ui(
                key, str(msg.chat_id), getattr(msg, "message_thread_id", None),
                f"❌ Ошибка команды: {html.escape(_rpc_error_text(exc))}", tracked=False,
            )
            return
        if handled:
            return
        await adapter._handle_command(update, context)

    async def _handle_console_command(self, msg: Any, key: str, cmd: str, args: str, connected: bool) -> bool:
        chat_id = str(msg.chat_id)
        thread_id = getattr(msg, "message_thread_id", None)
        ch = self.state.chat(key)
        if cmd in ("cancel", "leave"):
            await self.leave_current(key, chat_id, thread_id, cmd_msg=msg)
            return True
        if cmd in ("agents", "menu"):
            await self._custom_delete_command(msg)
            await self._show_agents(key, chat_id, thread_id)
            return True
        if cmd == "tghelp":
            await self._custom_delete_command(msg)
            await self._send_ui(key, chat_id, thread_id, self.HELP_TEXT, tracked=False)
            return True
        if cmd == "chats":
            await self._custom_delete_command(msg)
            profile = None
            t = self._target(key)
            if t:
                profile = str(t["profile"])
            elif ch.get("profile"):
                profile = str(ch["profile"])
            if profile:
                await self._show_chats(key, chat_id, thread_id, profile, 0)
            else:
                await self._show_agents(key, chat_id, thread_id)
            return True
        if cmd in ("q", "question", "questions"):
            await self._custom_delete_command(msg)
            open_cards = sorted((c for c in self.cards.values() if c.status == "open"), key=lambda c: c.start_ts)
            if not open_cards:
                await self._send_ui(key, chat_id, thread_id, "Открытых вопросов и запросов подтверждения нет.", tracked=False)
                return True
            if len(open_cards) == 1:
                card = open_cards[0]
                cur_view = self._views.get(key)
                if cur_view is not None and (
                    cur_view.profile != card.profile or cur_view.session_id != card.session_id
                ):
                    card.return_profile = cur_view.profile
                    card.return_session = cur_view.session_id
                    self._persist_card(card)
                    await self.state.save()
                await self._bind_target(key, chat_id, thread_id, card.profile, card.session_id, announce=True)
                return True
            lines = [f"❓ <b>Открытых вопросов/запросов: {len(open_cards)}</b>", ""]
            btns: list[list[tuple[str, str]]] = []
            for c in open_cards[:8]:
                what = "запрос" if c.kind == "approval" else "вопрос"
                lines.append(f"• <b>{html.escape(c.profile)}</b> · «{html.escape(_clip(self._card_title(c), 40))}» — {what}")
                btns.append([(f"➡️ {c.profile}: {_clip(self._card_title(c), 24)}", f"{CB_PREFIX}go:{c.token}")])
            await self._send_ui(key, chat_id, thread_id, "\n".join(lines), self._kb(btns), tracked=False)
            return True
        if cmd == "new":
            if connected or ch.get("profile"):
                await self._custom_delete_command(msg)
                profile = str((self._target(key) or {}).get("profile") or ch.get("profile") or "default")
                await self._create_and_open(key, chat_id, thread_id, profile)
                return True
            return False
        if cmd == "html" or cmd == "calls":
            await self._custom_delete_command(msg)
            view = self._views.get(key)
            if view is None or not self._target(key):
                await self._send_ui(
                    key, chat_id, thread_id,
                    "Сначала выберите чат (/chats) и подключитесь к нему — экспорт относится к открытому чату.",
                    tracked=False,
                )
                return True
            kind = "calls" if cmd == "calls" else "full"
            try:
                await self._send_export(view, kind)
            except Exception as exc:
                await self._send_ui(key, chat_id, thread_id, f"❌ Ошибка экспорта: {html.escape(_rpc_error_text(exc))}", tracked=False)
            return True
        if cmd == "refresh":
            await self._custom_delete_command(msg)
            view = self._views.get(key)
            if view is not None:
                try:
                    await self._resync_view(view)
                except Exception as exc:
                    logger.debug("tg-console: refresh resync failed: %s", _rpc_error_text(exc))
                await self._announce_target(view)
                await self._render(view, force=True)
            else:
                await self._show_agents(key, chat_id, thread_id)
            return True
        if cmd == "stop":
            if not connected:
                return False
            await self._custom_delete_command(msg)
            t = self._target(key)
            try:
                await self.pool.rpc(
                    str(t["profile"]), "session.interrupt", session_id=str(t["session_id"]), timeout=15.0
                )
                await self._send_ui(key, chat_id, thread_id, "⏹ Сигнал остановки отправлен.", tracked=False)
            except Exception as exc:
                await self._send_ui(key, chat_id, thread_id, f"❌ Не удалось остановить: {html.escape(_rpc_error_text(exc))}", tracked=False)
            return True
        if cmd in ("approve", "deny"):
            if not connected:
                return False
            await self._custom_delete_command(msg)
            t = self._target(key)
            profile, sid = str(t["profile"]), str(t["session_id"])
            cards = self._open_cards_for_session(profile, sid, "approval")
            if not cards:
                await self._send_ui(key, chat_id, thread_id, "Нет ожидающих запросов подтверждения.", tracked=False)
                return True
            card = cards[0]
            choice = "once" if cmd == "approve" else "deny"
            extra = args.split()[0].lower() if args else ""
            if cmd == "approve" and extra in ("session", "always", "once", "all"):
                choice = "once" if extra == "all" else extra
            if choice not in (card.choices or ["once", "deny"]):
                choice = "once" if cmd == "approve" else "deny"
            ok, status = await self._answer_cards(card, choice=choice)
            if not ok and status != "already_resolved":
                await self._send_ui(key, chat_id, thread_id, f"❌ Не удалось ответить: {html.escape(status)}", tracked=False)
            return True
        if cmd == "help":
            if not connected:
                return False
            await self._custom_delete_command(msg)
            await self._send_ui(key, chat_id, thread_id, self.HELP_TEXT, tracked=False)
            return True
        if connected:
            # неизвестная команда в режиме подключённого чата
            await self._custom_delete_command(msg)
            await self._send_ui(
                key, chat_id, thread_id,
                "⚠️ В режиме подключённого чата эта команда не выполняется.\n"
                "Доступно: /cancel, /chats, /agents, /new, /stop, /html, /calls, /refresh, /approve, /deny, /tghelp.\n"
                "Для обычного чата бота сначала выйдите: /cancel",
                tracked=False,
            )
            return True
        return False

    async def _create_and_open(self, key: str, chat_id: Any, thread_id: Any, profile: str) -> None:
        try:
            res = await self.pool.rpc(profile, "session.create", timeout=60.0)
            sid = str(res.get("stored_session_id") or res.get("session_id") or "")
            if not sid:
                raise RuntimeError("session.create не вернул session_id")
        except Exception as exc:
            await self._send_ui(key, chat_id, thread_id, f"❌ Не удалось создать чат у «{html.escape(profile)}»: {html.escape(_rpc_error_text(exc))}", tracked=False)
            return
        # новый чат: прежний target для этого TG-чата отпускаем; трекнутые сообщения чистим как меню
        ch = self.state.chat(key)
        old_menu = list(ch.get("menu") or [])
        if old_menu:
            await self._clear_menu(key, chat_id)
        prev = self._views.get(key)
        if prev is not None:
            await self._stop_view(prev)
        await self._bind_target(key, chat_id, thread_id, profile, sid, announce=True)

    # ---- text / media interception ---------------------------------

    async def _ptb_text(self, update: Any, context: Any) -> None:
        adapter = self.adapter
        msg = adapter._effective_update_message(update)
        if not msg or not msg.text:
            await adapter._handle_text_message(update, context)
            return
        authorized = adapter._is_user_authorized_from_message(msg)
        if authorized:
            await self._remember_chat(msg.chat_id, getattr(msg, "message_thread_id", None))
        key = self.key(msg.chat_id, getattr(msg, "message_thread_id", None))
        if not self._is_connected(key) or not authorized:
            await adapter._handle_text_message(update, context)
            return
        try:
            await self._handle_prompt_message(msg, key, msg.text, media=False)
        except Exception as exc:
            logger.exception("tg-console: text handling failed")
            await self._send_ui(
                key, str(msg.chat_id), getattr(msg, "message_thread_id", None),
                f"❌ Внутренняя ошибка консоли: {html.escape(_rpc_error_text(exc))}", tracked=False,
            )

    async def _ptb_media(self, update: Any, context: Any) -> None:
        adapter = self.adapter
        msg = adapter._effective_update_message(update)
        if not msg:
            await adapter._handle_media_message(update, context)
            return
        authorized = adapter._is_user_authorized_from_message(msg)
        if authorized:
            await self._remember_chat(msg.chat_id, getattr(msg, "message_thread_id", None))
        key = self.key(msg.chat_id, getattr(msg, "message_thread_id", None))
        if not self._is_connected(key) or not authorized:
            await adapter._handle_media_message(update, context)
            return
        if getattr(msg, "sticker", None):
            await self._send_ui(
                key, str(msg.chat_id), getattr(msg, "message_thread_id", None),
                "Стикеры в подключённом чате не отправляются агенту.", tracked=False,
            )
            return
        try:
            await self._handle_prompt_message(msg, key, msg.caption or "", media=True)
        except Exception as exc:
            logger.exception("tg-console: media handling failed")
            await self._send_ui(
                key, str(msg.chat_id), getattr(msg, "message_thread_id", None),
                f"❌ Внутренняя ошибка консоли: {html.escape(_rpc_error_text(exc))}", tracked=False,
            )

    # ---- callbacks --------------------------------------------------

    async def on_callback(self, update: Any, context: Any) -> None:
        try:
            from telegram.error import BadRequest

            _ = BadRequest
        except Exception:
            pass
        query = getattr(update, "callback_query", None)
        if not query:
            return
        adapter = self.adapter
        data = str(query.data or "")
        qmsg = getattr(query, "message", None)
        chat_id = str(getattr(qmsg, "chat_id", None) or getattr(query.from_user, "id", ""))
        thread_id = getattr(qmsg, "message_thread_id", None)
        try:
            allowed = adapter._is_callback_user_authorized(
                str(getattr(query.from_user, "id", "")),
                chat_id=chat_id,
                chat_type=str(getattr(getattr(qmsg, "chat", None), "type", "") or "private"),
                thread_id=str(thread_id) if thread_id is not None else None,
                user_name=getattr(query.from_user, "first_name", None),
            )
        except Exception:
            allowed = False
        if not allowed:
            with contextlib.suppress(Exception):
                await query.answer("Нет доступа", show_alert=True)
            return
        await self._remember_chat(chat_id, thread_id)
        key = self.key(chat_id, thread_id)
        try:
            with contextlib.suppress(Exception):
                await query.answer()
        except Exception:
            pass
        try:
            await self._route_callback(key, chat_id, thread_id, data)
        except Exception as exc:
            logger.exception("tg-console: callback %s failed", data)
            await self._send_ui(key, chat_id, thread_id, f"❌ Ошибка: {html.escape(_rpc_error_text(exc))}", tracked=False)

    async def _route_callback(self, key: str, chat_id: str, thread_id: Any, data: str) -> None:
        if not data.startswith(CB_PREFIX):
            return
        body = data[len(CB_PREFIX):]
        ch = self.state.chat(key)
        if body == "menu":
            await self._show_agents(key, chat_id, thread_id)
            return
        if body.startswith("l:"):
            rest = body[2:]
            profile, _, page_s = rest.rpartition(":")
            try:
                page = int(page_s)
            except ValueError:
                page = 0
            await self._show_chats(key, chat_id, thread_id, profile, page)
            return
        if body.startswith("o:"):
            try:
                idx = int(body[2:])
            except ValueError:
                return
            profile = str(ch.get("list_profile") or "")
            sids = ch.get("list_sids") or []
            if not profile or idx < 0 or idx >= len(sids):
                await self._send_ui(key, chat_id, thread_id, "Список устарел — откройте /chats ещё раз.", tracked=False)
                return
            sid = str(sids[idx])
            # удалить список-меню (карточки навигации) и открыть чат
            await self._clear_menu(key, chat_id)
            await self._bind_target(key, chat_id, thread_id, profile, sid, announce=True)
            return
        if body.startswith("new:"):
            profile = body[4:] or str(ch.get("profile") or "default")
            await self._clear_menu(key, chat_id)
            await self._create_and_open(key, chat_id, thread_id, profile)
            return
        if body == "cancel":
            await self.leave_current(key, chat_id, thread_id)
            return
        if body == "ref":
            await self._clear_menu(key, chat_id)
            view = self._views.get(key)
            if view is not None:
                try:
                    await self._resync_view(view)
                except Exception:
                    pass
                await self._announce_target(view)
                await self._render(view, force=True)
            else:
                await self._show_agents(key, chat_id, thread_id)
            return
        if body in ("html", "calls"):
            view = self._views.get(key)
            if view is None:
                await self._send_ui(key, chat_id, thread_id, "Сначала откройте чат заново: /chats", tracked=False)
                return
            await self._send_export(view, "calls" if body == "calls" else "full")
            return
        if body == "hist":
            view = self._views.get(key)
            if view is None:
                return
            meta = session_meta(view.profile, view.session_id) or {"message_count": 0}
            mid = await self._send_ui(
                key, chat_id, thread_id, self._history_text(view.profile, view.session_id, meta), tracked=False
            )
            _ = mid
            return
        if body == "stop":
            t = self._target(key)
            if not t:
                return
            try:
                await self.pool.rpc(
                    str(t["profile"]), "session.interrupt", session_id=str(t["session_id"]), timeout=15.0
                )
                await self._send_ui(key, chat_id, thread_id, "⏹ Сигнал остановки отправлен.", tracked=False)
            except Exception as exc:
                await self._send_ui(key, chat_id, thread_id, f"❌ {html.escape(_rpc_error_text(exc))}", tracked=False)
            return
        if body.startswith("go:"):
            token = body[3:]
            card = self.cards.get(token)
            if card is None:
                await self._send_ui(key, chat_id, thread_id, "Запрос уже неактуален.", tracked=False)
                return
            # если открыт другой чат — запомним, куда вернуться после ответа
            cur_view = None
            norm_thread = int(thread_id) if thread_id else None
            for v in self._views.values():
                if str(v.chat_id) == str(chat_id) and (v.thread_id or None) == norm_thread:
                    cur_view = v
                    break
            if cur_view is not None and (
                cur_view.profile != card.profile or cur_view.session_id != card.session_id
            ):
                card.return_profile = cur_view.profile
                card.return_session = cur_view.session_id
                self._persist_card(card)
                await self.state.save()
            await self._bind_target(key, chat_id, thread_id, card.profile, card.session_id, announce=True)
            return
        if body.startswith("ans:"):
            rest = body[4:]
            token, _, choice_s = rest.partition(":")
            card = self.cards.get(token)
            if card is None or card.kind != "clarify":
                await self._send_ui(key, chat_id, thread_id, "Вопрос уже неактуален.", tracked=False)
                return
            if card.status != "open":
                await self._send_ui(key, chat_id, thread_id, "Вопрос уже закрыт.", tracked=False)
                return
            if choice_s == "skip":
                answer = ""
            else:
                try:
                    answer = card.choices[int(choice_s)]
                except (ValueError, IndexError):
                    return
            ok, status = await self._answer_cards(card, answer=answer)
            if not ok and status != "already_resolved":
                await self._send_ui(key, chat_id, thread_id, f"❌ Не удалось ответить: {html.escape(status)}", tracked=False)
            return
        if body.startswith("apc:"):
            rest = body[4:]
            token, _, choice = rest.partition(":")
            card = self.cards.get(token)
            if card is None or card.kind != "approval":
                await self._send_ui(key, chat_id, thread_id, "Запрос уже неактуален.", tracked=False)
                return
            if card.status != "open":
                await self._send_ui(key, chat_id, thread_id, "Запрос уже закрыт.", tracked=False)
                return
            ok, status = await self._answer_cards(card, choice=choice)
            if not ok and status != "already_resolved":
                await self._send_ui(key, chat_id, thread_id, f"❌ Не удалось ответить: {html.escape(status)}", tracked=False)
            return

    # ---- shutdown ---------------------------------------------------

    async def shutdown(self) -> None:
        bg = self._bg_task
        self._bg_task = None
        if bg is not None and not bg.done():
            bg.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await bg
        for w in list(self._watchers.values()):
            with contextlib.suppress(Exception):
                await self._stop_watcher(w)
        self._watchers.clear()
        for card in list(self.cards.values()):
            self._cancel_card_timer(card)
        for view in list(self._views.values()):
            with contextlib.suppress(Exception):
                await self._stop_view(view)
        with contextlib.suppress(Exception):
            await self.pool.close_all()


def attach_to_adapter(native: Any, adapter: Any) -> None:
    """Фабрика платформенных хендлеров (вызывается Telegram-адаптером при connect)."""
    try:
        console = getattr(adapter, "_tg_console", None)
        if console is None:
            console = Console(adapter)
            adapter._tg_console = console
        console.wire(native)
    except Exception:
        logger.exception("tg-console: factory failed")
