import asyncio
import hashlib
import json

import pytest
from unittest.mock import AsyncMock, MagicMock, patch

import services.searchService as searchModule
from services.searchService import _searchChunks, searchResumeChunks


# ---------- pgvector 검색 결과 반환 ----------

def testSearchChunksReturnsContentAndSimilarity():
    """_searchChunks가 content/similarity 키를 가진 dict 리스트를 반환하는지"""
    fakeEmbedding = [0.0] * 1536

    mockCursor = MagicMock()
    mockCursor.fetchall.return_value = [
        ("안녕하세요, 저는 백엔드 개발자입니다.", 0.92),
        ("Python과 FastAPI를 주로 사용합니다.", 0.87),
    ]
    mockConn = MagicMock()
    mockConn.cursor.return_value = mockCursor

    with patch("psycopg2.connect", return_value=mockConn), \
         patch("services.searchService.register_vector"):
        results = _searchChunks(fakeEmbedding, topK=2)

    assert len(results) == 2
    assert results[0]["content"] == "안녕하세요, 저는 백엔드 개발자입니다."
    assert abs(results[0]["similarity"] - 0.92) < 1e-6
    assert results[1]["content"] == "Python과 FastAPI를 주로 사용합니다."
    assert all("content" in r and "similarity" in r for r in results)


def testSearchChunksTopKLimit():
    """topK 인자 값이 SQL LIMIT에 전달되는지 확인"""
    fakeEmbedding = [0.0] * 1536

    mockCursor = MagicMock()
    mockCursor.fetchall.return_value = []
    mockConn = MagicMock()
    mockConn.cursor.return_value = mockCursor

    with patch("psycopg2.connect", return_value=mockConn), \
         patch("services.searchService.register_vector"):
        _searchChunks(fakeEmbedding, topK=3)

    executedSql, executedParams = mockCursor.execute.call_args[0]
    assert executedParams[2] == 3


# ---------- Redis 캐시 hit / miss ----------

@pytest.mark.asyncio
async def testCacheHitReturnsCachedData():
    """캐시 hit: Redis에 값이 있으면 DB 조회 없이 반환"""
    cachedData = [{"content": "경력 3년", "similarity": 0.95}]

    with patch.object(searchModule, "redisClient") as mockRedis, \
         patch.object(asyncio, "to_thread") as mockToThread:
        mockRedis.get.return_value = json.dumps(cachedData)

        result = await searchResumeChunks("경력")

    assert result == cachedData
    mockToThread.assert_not_called()


@pytest.mark.asyncio
async def testCacheMissCallsDbAndStoresResult():
    """캐시 miss: 임베딩 + DB 조회 후 Redis에 결과를 저장"""
    fakeEmbedding = [0.1] * 1536
    fakeResults = [{"content": "기술 스택: Python", "similarity": 0.88}]
    query = "기술 스택"
    expectedKey = f"search:{hashlib.md5(query.encode()).hexdigest()}"

    # asyncio.to_thread 첫 번째 호출 → 임베딩, 두 번째 호출 → 검색 결과
    mockToThread = AsyncMock(side_effect=[fakeEmbedding, fakeResults])

    with patch.object(searchModule, "redisClient") as mockRedis, \
         patch.object(asyncio, "to_thread", mockToThread):
        mockRedis.get.return_value = None

        result = await searchResumeChunks(query)

    assert result == fakeResults
    mockRedis.setex.assert_called_once_with(expectedKey, 3600, json.dumps(fakeResults))
