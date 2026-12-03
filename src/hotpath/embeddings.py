"""Deterministic 128-dim semantic embeddings for reproducible vector search & recall@k."""

from functools import lru_cache
import hashlib
import math
import numpy as np

TOPICS = [
    "billing",
    "authentication",
    "deployment",
    "kubernetes",
    "mongodb",
    "latency",
    "preferences",
    "calendar",
    "security",
    "debugging",
    "onboarding",
    "analytics",
    "compliance",
    "incident",
    "pricing",
    "workflow",
]


def _topic_basis(dim: int = 128) -> dict[str, np.ndarray]:
    basis: dict[str, np.ndarray] = {}
    for idx, topic in enumerate(TOPICS):
        rng = np.random.default_rng(10_000 + idx)
        vec = rng.normal(0.0, 1.0, size=dim).astype(np.float32)
        norm = np.linalg.norm(vec)
        basis[topic] = vec / (norm if norm > 0 else 1.0)
    return basis


_TOPIC_BASIS_CACHE: dict[int, dict[str, np.ndarray]] = {}


@lru_cache(maxsize=16384)
def _token_projection(tok: str, dim: int) -> tuple[tuple[int, ...], tuple[float, ...]]:
    digest = hashlib.blake2b(tok.encode("utf-8"), digest_size=16).digest()
    seed = int.from_bytes(digest[:8], "little")
    rng = np.random.default_rng(seed)
    dims = tuple(int(d) for d in rng.integers(0, dim, size=8))
    signs = tuple(float(s) * 0.35 for s in rng.choice([-1.0, 1.0], size=8))
    return dims, signs


@lru_cache(maxsize=8192)
def _embed_text_tuple(text: str, topic: str | None = None, dim: int = 128) -> tuple[float, ...]:
    """Cached tuple implementation to prevent callers mutating cached vectors."""
    if dim not in _TOPIC_BASIS_CACHE:
        _TOPIC_BASIS_CACHE[dim] = _topic_basis(dim)
    basis = _TOPIC_BASIS_CACHE[dim]

    vec = np.zeros(dim, dtype=np.float32)
    lower = text.lower()

    # Add topic signal if explicitly provided or matched in text
    if topic and topic in basis:
        vec += 1.8 * basis[topic]
    for t_name, t_vec in basis.items():
        if t_name in lower:
            vec += 0.9 * t_vec

    # Character/word hashed random projection for fine-grained similarity
    tokens = [tok for tok in lower.replace(",", " ").replace(".", " ").split() if tok]
    if not tokens:
        tokens = [lower or "empty"]
    for tok in tokens:
        dims, signs = _token_projection(tok, dim)
        for d, s in zip(dims, signs):
            vec[d] += s

    norm = float(np.linalg.norm(vec))
    if norm < 1e-8 or math.isnan(norm):
        vec[0] = 1.0
        norm = 1.0
    vec = vec / norm
    return tuple(float(x) for x in vec)


def embed_text(text: str, topic: str | None = None, dim: int = 128) -> list[float]:
    """Generate a normalized deterministic embedding combining topic structure and token n-grams."""
    return list(_embed_text_tuple(text, topic=topic, dim=dim))
