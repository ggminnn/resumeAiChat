import os

import redis as redisLib
from fastapi import APIRouter
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from services.chatService import streamChatResponse
from services.searchService import searchResumeChunks
from services.sessionService import SessionService

router = APIRouter()

redisClient = redisLib.from_url(
    os.environ.get("REDIS_URL", "redis://localhost:6379"),
    decode_responses=True,
)
sessionService = SessionService(redisClient)


class ChatRequest(BaseModel):
    sessionId: str | None = None
    message: str


@router.post("/session")
async def createSession():
    sessionId = sessionService.createSession()
    return {"sessionId": sessionId}


@router.get("/session/{sessionId}")
async def getSessionHistory(sessionId: str):
    history = sessionService.getHistory(sessionId)
    return {"sessionId": sessionId, "history": history}


@router.delete("/session/{sessionId}")
async def deleteSession(sessionId: str):
    sessionService.clearSession(sessionId)
    return {"message": "세션이 초기화되었습니다."}


@router.post("/chat")
async def chat(request: ChatRequest):
    sessionId = request.sessionId or sessionService.createSession()

    chunks = await searchResumeChunks(request.message)
    history = sessionService.getHistory(sessionId)
    sessionService.appendMessage(sessionId, "user", request.message)

    return StreamingResponse(
        streamChatResponse(request.message, chunks, history, sessionId, sessionService),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
            "X-Session-Id": sessionId,
        },
    )
