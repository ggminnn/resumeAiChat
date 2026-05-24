import pytest
from unittest.mock import MagicMock, patch

from services.searchService import _getEmbedding


# ---------- 임베딩 벡터 차원 확인 ----------

def testEmbeddingVectorDimension():
    """text-embedding-3-small 임베딩이 1536차원을 반환하는지 확인"""
    fakeEmbedding = [0.0] * 1536
    mockResponse = MagicMock()
    mockResponse.data = [MagicMock(embedding=fakeEmbedding)]

    mockClient = MagicMock()
    mockClient.embeddings.create.return_value = mockResponse

    with patch("services.searchService.getOpenaiClient", return_value=mockClient):
        result = _getEmbedding("테스트 쿼리")

    assert len(result) == 1536


def testEmbeddingCallsCorrectModel():
    """text-embedding-3-small 모델로 API를 호출하는지 확인"""
    fakeEmbedding = [0.0] * 1536
    mockResponse = MagicMock()
    mockResponse.data = [MagicMock(embedding=fakeEmbedding)]

    mockClient = MagicMock()
    mockClient.embeddings.create.return_value = mockResponse

    with patch("services.searchService.getOpenaiClient", return_value=mockClient):
        _getEmbedding("모델 확인 쿼리")

    _, callKwargs = mockClient.embeddings.create.call_args
    assert callKwargs.get("model") == "text-embedding-3-small"


# ---------- 청크 분할 로직 (500자 단위, 100자 overlap) ----------

def chunkText(content: str, chunkSize: int = 500, overlap: int = 100) -> list[str]:
    """Airflow DAG의 chunkResume와 동일한 순수 분할 함수"""
    chunks = []
    i = 0
    while i < len(content):
        chunk = content[i: i + chunkSize]
        if chunk.strip():
            chunks.append(chunk)
        i += chunkSize - overlap
    return chunks


def testChunkSplitProducesCorrectCount():
    """1200자 텍스트 → stride 400 → 3개 청크 생성 확인"""
    content = "가" * 1200
    chunks = chunkText(content)

    # i=0(0~499), i=400(400~899), i=800(800~1199) → 3개
    assert len(chunks) == 3


def testChunkSplitMaxSizeNotExceeded():
    """각 청크의 최대 길이가 500자를 초과하지 않는지 확인"""
    content = "나" * 2000
    chunks = chunkText(content)

    assert all(len(c) <= 500 for c in chunks)


def testChunkSplitOverlapContent():
    """인접한 두 청크가 100자 오버랩을 공유하는지 확인"""
    content = "다" * 1000
    chunks = chunkText(content)

    # chunk[0][-100:] == chunk[0:500][400:500] == chunk[1][400:900][:100]
    assert chunks[0][-100:] == chunks[1][:100]


def testChunkSplitSkipsBlankChunks():
    """순수 공백 청크는 결과에서 제외되는지 확인"""
    # chunkSize=10, overlap=2, stride=8
    # i=8: content[8:18] = " "*10 → 공백만 → 제외됨
    content = "AA" + " " * 20 + "BB"
    chunks = chunkText(content, chunkSize=10, overlap=2)

    assert all(c.strip() for c in chunks)


def testChunkSplitShortContent():
    """500자 미만의 짧은 텍스트는 청크 1개로 반환"""
    content = "짧은 이력서 내용"
    chunks = chunkText(content)

    assert len(chunks) == 1
    assert chunks[0] == content
