"""Structural image-container checks for stand-alone functional tools."""

import struct
import zlib


class InvalidImage(ValueError):  # noqa: N818 - retain public exception name
    pass


def image_extension(content: bytes) -> str:
    """Recognize bounded image containers; never save unknown payloads as images."""
    if not isinstance(content, bytes):
        raise InvalidImage("image_bytes_required")
    if content.startswith(b"\x89PNG\r\n\x1a\n"):
        offset, kinds, compressed = 8, [], bytearray()
        while offset + 12 <= len(content):
            size = int.from_bytes(content[offset : offset + 4], "big")
            kind = content[offset + 4 : offset + 8]
            end = offset + 8 + size
            if end + 4 > len(content):
                break
            data = content[offset + 8 : end]
            if zlib.crc32(kind + data) != int.from_bytes(content[end : end + 4], "big"):
                break
            kinds.append(kind)
            if kind == b"IHDR":
                if size != 13 or not all(struct.unpack(">II", data[:8])):
                    break
            if kind == b"IDAT":
                compressed.extend(data)
            offset = end + 4
            if kind == b"IEND":
                if (
                    size == 0
                    and kinds[0] == b"IHDR"
                    and compressed
                    and offset == len(content)
                ):
                    decoder = zlib.decompressobj()
                    try:
                        decoded = decoder.decompress(
                            bytes(compressed), 32 * 1024 * 1024
                        )
                    except zlib.error:
                        raise InvalidImage("invalid_png") from None
                    if decoded and decoder.eof and not decoder.unused_data:
                        return "png"
                break
    elif content.startswith(b"\xff\xd8\xff") and content.endswith(b"\xff\xd9"):
        # Require a frame header with positive dimensions and a scan marker.
        for marker in (b"\xff\xc0", b"\xff\xc1", b"\xff\xc2"):
            index = content.find(marker, 2)
            if index >= 0 and index + 10 < len(content):
                height, width = struct.unpack(">HH", content[index + 5 : index + 9])
                if height and width and b"\xff\xda" in content[index + 10 : -2]:
                    return "jpg"
    elif content.startswith(b"RIFF") and content[8:12] == b"WEBP":
        if len(content) >= 30 and int.from_bytes(content[4:8], "little") + 8 == len(
            content
        ):
            kind, size = content[12:16], int.from_bytes(content[16:20], "little")
            if size > 0 and 20 + size + size % 2 <= len(content):
                if (kind == b"VP8 " and content[23:26] == b"\x9d\x01\x2a") or (
                    kind == b"VP8L" and content[20:21] == b"\x2f"
                ):
                    return "webp"
    raise InvalidImage("unsupported_or_invalid_image")
