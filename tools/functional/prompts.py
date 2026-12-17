"""Canonical local trial inputs; text and image acceptance are independent."""

import json
import re

# Owner prompts.py at 213e3469755733c585177af080e20ef184e849ad; typo retained.
IMAGE_PROMPTS = (
    "нарисованный кот самурай, в визуальном стиле, Нихонга",
    "нарисованный кот самурай, в визуальном стиле проиведений лавкрафта",
)
TEXT_PROMPTS = (
    "Напиши только короткий заголовок на русском языке о коте-самурае, от 2 до 8 слов. Без пояснений.",
    'Верни только JSON-объект без Markdown с полями "title" (заголовок на русском языке о коте-самурае, от 2 до 8 слов, до 120 символов, без пояснений) и "tags" (массив из двух непустых строк).',
)


def _russian_title(value):
    """Accept a bounded plain title; reject recognizable wrappers/commentary.

    This is structural acceptance, not semantic detection of every reasoning text.
    """
    if not isinstance(value, str):
        return False
    title = value.strip()
    if not 2 <= len(title.split()) <= 8 or len(title) > 120:
        return False
    if not re.fullmatch(r"[А-Яа-яЁё]+(?:[- ][А-Яа-яЁё]+)*[.!?]?", title):
        return False
    return not re.match(
        r"(?:вот|конечно|заголовок|ответ|рассуждение|анализ|нужно|надо|"
        r"сначала|давайте|думаю|я|итак|пояснение|готово|хорошо|следует|"
        r"пользователь|требуется|необходимо|попробуем)\b",
        title,
        re.IGNORECASE,
    )


def text_checks(content, prompt_index):
    """Bounded structural acceptance, not a judgment of model quality or billing."""
    nonempty = isinstance(content, str) and bool(content.strip())
    checks = {"nonempty_text": nonempty}
    if prompt_index == 1:
        checks["russian_short_title"] = _russian_title(content)
    else:
        try:
            value = json.loads(content) if nonempty else None
        except (ValueError, TypeError):
            value = None
        checks["machine_readable_json"] = bool(
            isinstance(value, dict)
            and set(value) == {"title", "tags"}
            and _russian_title(value["title"])
            and isinstance(value["tags"], list)
            and len(value["tags"]) == 2
            and all(isinstance(tag, str) and tag.strip() for tag in value["tags"])
        )
    return checks
