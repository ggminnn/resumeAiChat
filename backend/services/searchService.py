import os
import json
import hashlib
import asyncio

import numpy as np
import psycopg2
import redis as redisLib
from openai import OpenAI
from pgvector.psycopg2 import register_vector

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/resumedb")
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379")

redisClient = redisLib.from_url(REDIS_URL, decode_responses=True)


def getOpenaiClient() -> OpenAI:
    return OpenAI(api_key=os.environ.get("OPENAI_API_KEY"))


def _getEmbedding(query: str) -> list[float]:
    response = getOpenaiClient().embeddings.create(
        model="text-embedding-3-small",
        input=query,
    )
    return response.data[0].embedding


def _searchChunks(queryEmbedding: list[float], topK: int) -> list[dict]:
    conn = psycopg2.connect(DATABASE_URL)
    try:
        register_vector(conn)
        embeddingArray = np.array(queryEmbedding, dtype=np.float32)
        cur = conn.cursor()
        cur.execute(
            """
            SELECT content, 1 - (embedding <=> %s::vector) AS similarity
            FROM resume_chunks
            ORDER BY embedding <=> %s::vector
            LIMIT %s
            """,
            (embeddingArray, embeddingArray, topK),
        )
        rows = cur.fetchall()
        return [{"content": row[0], "similarity": float(row[1])} for row in rows]
    finally:
        conn.close()


async def searchResumeChunks(query: str, topK: int = 5) -> list[dict]:
    cacheKey = f"search:{hashlib.md5(query.encode()).hexdigest()}"
    cached = redisClient.get(cacheKey)
    if cached:
        return json.loads(cached)

    embedding = await asyncio.to_thread(_getEmbedding, query)
    results = await asyncio.to_thread(_searchChunks, embedding, topK)

    redisClient.setex(cacheKey, 3600, json.dumps(results))
    return results
