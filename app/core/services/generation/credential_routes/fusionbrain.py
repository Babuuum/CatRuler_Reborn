"""The legacy FusionBrain route is unavailable until its contract is confirmed."""

from .text import CredentialRouteError


async def fusionbrain_image() -> bytes:
    """An explicit hold; does not accept credentials or construct a transport."""
    raise CredentialRouteError("fusionbrain_contract_unverified")
