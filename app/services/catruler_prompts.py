"""Cat prompt vocabulary shared by the scheduled post and local comparisons."""

# Adapted from Babuuum/CatRuler prompts.py at 213e3469755733c585177af080e20ef184e849ad.
ROLES = ("рыбак", "самурай", "инженер", "лучник", "байкер")
STYLES = (
    "под сакурой",
    "в стиле поп-арт",
    "в стиле Нихонга",
    "в стиле Ренессанса",
    "в стиле VHS horror",
    "в стиле Лавкрафта",
    "в стиле киберпанка",
    "в стиле аниме",
)


def render_cat_prompt(role: str, style: str, *, name: str | None = None) -> str:
    subject = f"{role} по имени {name}" if name is not None else role
    return f"Нарисованный кот {subject}, {style}. Один кот в кадре, без текста и логотипов."
