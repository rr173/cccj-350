"""Two deterministic, distinctly patterned byte generators for fake recordings.

The data is generated at runtime (nothing large is committed) and every byte
is an O(1) function of (variant, index), so resources can be much larger than
memory.  The two variants share no long stretches of identical bytes, which
makes it easy to prove that content from different ETags is never spliced.
"""

VARIANTS = (1, 2)


def byte_at(variant: int, index: int) -> int:
    if variant == 1:
        # Slow saw-tooth plus a slowly rotating offset.
        return ((index & 0xFF) + (index // 131) + 0x11) & 0xFF
    if variant == 2:
        # XOR-sweep with a different stride; visually/statistically distinct.
        return ((index * 73) ^ (index >> 5) ^ 0x5A) & 0xFF
    raise ValueError(f"unknown variant {variant!r}")


def render(variant: int, start: int, length: int) -> bytes:
    """Return ``length`` bytes of ``variant`` beginning at offset ``start``."""
    if start < 0 or length < 0:
        raise ValueError("start/length must be non-negative")
    return bytes(byte_at(variant, start + i) for i in range(length))


def check_segment(variant: int, start: int, data: bytes) -> None:
    """Raise AssertionError if ``data`` does not match the variant pattern."""
    expected = render(variant, start, len(data))
    if data != expected:
        raise AssertionError(
            f"content mismatch for variant {variant} at offset {start}"
        )
