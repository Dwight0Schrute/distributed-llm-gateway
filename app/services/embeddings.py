import math
import re
import zlib
from app.config import settings

STOP_WORDS = {
    "a", "an", "the", "is", "are", "was", "were", "be", "been", "being",
    "in", "on", "at", "to", "for", "of", "with", "by", "about", "into",
    "how", "does", "do", "did", "what", "please", "can", "could", "would",
    "you", "me", "my", "tell", "explain", "describe", "give", "hey", "hi"
}


def simple_stem(word: str) -> str:
    if len(word) > 6 and word.endswith("ing"):
        return word[:-3]
    if len(word) > 5 and word.endswith("ed"):
        return word[:-2]
    if len(word) > 5 and word.endswith("es"):
        return word[:-2]
    if len(word) > 4 and word.endswith("s") and not word.endswith("ss"):
        return word[:-1]
    return word


def extract_clean_tokens(text: str) -> list:
    lowered = text.lower()
    cleaned = re.sub(r"[^a-z0-9\s]", " ", lowered)
    raw_words = cleaned.split()

    tokens = []
    for word in raw_words:
        if word in STOP_WORDS:
            continue
        stemmed = simple_stem(word)
        if stemmed:
            tokens.append(stemmed)

    if not tokens:
        return raw_words
    return tokens


def add_hashed_feature(vector: list, feature: str, weight: float, dimensions: int):
    digest = zlib.crc32(feature.encode("utf-8"))
    bucket = digest % dimensions
    sign = 1.0
    if (digest >> 16) % 2 == 1:
        sign = -1.0
    vector[bucket] += sign * weight


def build_local_embedding(text: str, dimensions: int = 128) -> list:
    vector = [0.0] * dimensions
    tokens = extract_clean_tokens(text)

    for index, token in enumerate(tokens):
        add_hashed_feature(vector, f"w:{token}", 2.0, dimensions)

        if index + 1 < len(tokens):
            bigram = f"b:{token}_{tokens[index + 1]}"
            add_hashed_feature(vector, bigram, 1.4, dimensions)

        if len(token) >= 4:
            for pos in range(len(token) - 3):
                char_gram = f"c:{token[pos:pos + 4]}"
                add_hashed_feature(vector, char_gram, 0.4, dimensions)

    norm_sq = 0.0
    for val in vector:
        norm_sq += val * val

    norm = math.sqrt(norm_sq)
    if norm == 0.0:
        vector[0] = 1.0
        return vector

    normalized = []
    for val in vector:
        normalized.append(round(val / norm, 6))
    return normalized


async def get_embedding(text: str, http_client=None) -> list:
    if settings.embedding_provider == "openai" and http_client is not None:
        url = f"{settings.openai_base_url}/embeddings"
        headers = {"Authorization": f"Bearer {settings.openai_api_key}"}
        payload = {
            "input": text,
            "model": "text-embedding-3-small",
            "dimensions": 128
        }
        response = await http_client.post(url, json=payload, headers=headers, timeout=3.0)
        if response.status_code == 200:
            data = response.json()
            return data["data"][0]["embedding"]

    return build_local_embedding(text, 128)


def cosine_similarity(vec_a: list, vec_b: list) -> float:
    dot_total = 0.0
    for idx in range(min(len(vec_a), len(vec_b))):
        dot_total += vec_a[idx] * vec_b[idx]
    return dot_total


def format_pgvector(vector: list) -> str:
    parts = []
    for val in vector:
        parts.append(f"{val:.6f}")
    joined = ",".join(parts)
    return f"[{joined}]"
