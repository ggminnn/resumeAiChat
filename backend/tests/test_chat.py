import json

import pytest
from unittest.mock import MagicMock, patch

from services.chatService import streamChatResponse


async def _collectEvents(gen) -> list[str]:
    return [event async for event in gen]


# ---------- SSE 스트리밍 응답 형식 확인 ----------

@pytest.mark.asyncio
async def testAllSseEventsHaveDataPrefix():
    """스트리밍 응답의 모든 이벤트가 'data: '로 시작하는지 확인"""
    chunks = [{"content": "경력 3년", "similarity": 0.9}]
    mockSessionService = MagicMock()

    async def fakeGeminiStream(*args, **kwargs):
        yield "안녕"
        yield "하세요"

    with patch("services.chatService._streamGemini", new=fakeGeminiStream):
        events = await _collectEvents(
            streamChatResponse("안녕", chunks, [], "sid-1", mockSessionService)
        )

    assert len(events) > 0
    assert all(e.startswith("data: ") for e in events)


@pytest.mark.asyncio
async def testSseTokenAndDoneEventFormat():
    """token 이벤트의 JSON 구조 확인 및 마지막 이벤트가 done인지 확인"""
    chunks = [{"content": "경력 3년", "similarity": 0.9}]
    mockSessionService = MagicMock()

    async def fakeGeminiStream(*args, **kwargs):
        yield "토큰내용"

    with patch("services.chatService._streamGemini", new=fakeGeminiStream):
        events = await _collectEvents(
            streamChatResponse("질문", chunks, [], "sid-1", mockSessionService)
        )

    tokenEvents = [e for e in events if '"token"' in e]
    assert len(tokenEvents) >= 1

    parsedToken = json.loads(tokenEvents[0][len("data: "):])
    assert parsedToken["type"] == "token"
    assert parsedToken["content"] == "토큰내용"

    parsedDone = json.loads(events[-1][len("data: "):])
    assert parsedDone["type"] == "done"


# ---------- Gemini 실패 → OpenAI 폴백 ----------

@pytest.mark.asyncio
async def testGeminiFallbackToOpenai():
    """Gemini 오류 발생 시 OpenAI로 폴백하여 응답을 생성하는지 확인"""
    chunks = [{"content": "기술스택: Python", "similarity": 0.9}]
    mockSessionService = MagicMock()

    async def failingGemini(*args, **kwargs):
        raise Exception("Gemini API Error")
        yield  # async generator로 인식되도록

    async def fakeOpenAIStream(*args, **kwargs):
        yield "OpenAI 응답 토큰"

    with patch("services.chatService._streamGemini", new=failingGemini), \
         patch("services.chatService._streamOpenAI", new=fakeOpenAIStream):
        events = await _collectEvents(
            streamChatResponse("질문", chunks, [], "sid-1", mockSessionService)
        )

    # json.dumps가 한글을 \uXXXX로 이스케이프하므로 JSON 파싱 후 content 확인
    parsedContents = [
        json.loads(e[len("data: "):])["content"]
        for e in events
        if '"content"' in e
    ]
    assert any("OpenAI로 전환" in c for c in parsedContents)
    assert any("OpenAI 응답 토큰" in c for c in parsedContents)


@pytest.mark.asyncio
async def testGeminiFallbackSavesOpenaiResponse():
    """OpenAI 폴백 응답이 세션에 저장되는지 확인"""
    chunks = [{"content": "기술스택", "similarity": 0.9}]
    mockSessionService = MagicMock()

    async def failingGemini(*args, **kwargs):
        raise Exception("Gemini Error")
        yield

    async def fakeOpenAIStream(*args, **kwargs):
        yield "저장될 응답"

    with patch("services.chatService._streamGemini", new=failingGemini), \
         patch("services.chatService._streamOpenAI", new=fakeOpenAIStream):
        await _collectEvents(
            streamChatResponse("질문", chunks, [], "sid-save", mockSessionService)
        )

    mockSessionService.appendMessage.assert_called_once_with(
        "sid-save", "assistant", "저장될 응답"
    )
