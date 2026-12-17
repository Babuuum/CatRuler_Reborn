from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from app.repositories import catruler_model_priority_repo
from app.services.model_availability_service import validate_selection


def validate_chain(kind: str, keys: tuple[str, ...]) -> None:
    if kind not in {"text", "image"} or len(keys) > 3 or len(set(keys)) != len(keys):
        raise ValueError("Invalid modality or priority chain")
    for key in keys:
        validate_selection(kind, key)


async def get_model_priorities(
    db: AsyncSession, channel_id: UUID
) -> dict[str, tuple[str, ...]]:
    ranked: dict[str, list[str]] = {"text": [], "image": []}
    for kind, position, model_key in await catruler_model_priority_repo.get_ranked_rows(
        db, channel_id
    ):
        if kind not in ranked or position != len(ranked[kind]) + 1:
            raise ValueError("Invalid stored priority sequence")
        ranked[kind].append(model_key)
    result = {kind: tuple(keys) for kind, keys in ranked.items()}
    for kind, keys in result.items():
        validate_chain(kind, keys)
    return result


async def replace_model_priorities(
    db: AsyncSession,
    *,
    channel_id: UUID,
    owner_id: UUID,
    text: tuple[str, ...],
    image: tuple[str, ...],
) -> None:
    chains = {"text": text, "image": image}
    for kind, keys in chains.items():
        validate_chain(kind, keys)
    try:
        if not await catruler_model_priority_repo.replace_ranked_rows(
            db, channel_id, owner_id, chains
        ):
            raise ValueError("Channel does not match the VK owner")
        await db.commit()
    except Exception:
        await db.rollback()
        raise
