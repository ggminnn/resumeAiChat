import os
import json
from typing import AsyncGenerator

import google.generativeai as genai
from openai import AsyncOpenAI

GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "")
OPENAI_API_KEY = os.environ.get("OPENAI_API_KEY", "")

SYSTEM_INSTRUCTION = (
    "당신은 이력서 기반 AI 어시스턴트입니다.\n"
    "아래 제공된 이력서 정보를 바탕으로 질문에 정확하게 답변하세요.\n"
    "이력서에 없는 정보는 '이력서에서 확인할 수 없습니다'라고 답하세요.\n"
    "항상 한국어로 답변하세요."
)


def _buildContextText(chunks: list[dict]) -> str:
    if not chunks:
        return "이력서 데이터가 없습니다. Airflow DAG을 먼저 실행해주세요."
    return "\n\n---\n\n".join(c["content"] for c in chunks)


def _buildGeminiHistory(history: list[dict]) -> list[dict]:
    return [
        {"role": "user" if msg["role"] == "user" else "model", "parts": [msg["content"]]}
        for msg in history
    ]


async def _streamGemini(
    userMessage: str,
    history: list[dict],
    contextText: str,
) -> AsyncGenerator[str, None]:
    genai.configure(api_key=GEMINI_API_KEY)
    model = genai.GenerativeModel(
        model_name="gemini-2.0-flash",
        system_instruction=f"{SYSTEM_INSTRUCTION}\n\n## 이력서 정보:\n{contextText}",
    )
    chat = model.start_chat(history=_buildGeminiHistory(history))
    response = await chat.send_message_async(userMessage, stream=True)
    async for chunk in response:
        if hasattr(chunk, "text") and chunk.text:
            yield chunk.text


async def _streamOpenAI(
    userMessage: str,
    history: list[dict],
    contextText: str,
) -> AsyncGenerator[str, None]:
    client = AsyncOpenAI(api_key=OPENAI_API_KEY)
    messages = [
        {"role": "system", "content": f"{SYSTEM_INSTRUCTION}\n\n## 이력서 정보:\n{contextText}"}
    ]
    for msg in history:
        messages.append({"role": msg["role"], "content": msg["content"]})
    messages.append({"role": "user", "content": userMessage})

    stream = await client.chat.completions.create(
        model="gpt-4o-mini",
        messages=messages,
        stream=True,
    )
    async for chunk in stream:
        delta = chunk.choices[0].delta
        if delta.content:
            yield delta.content


async def streamChatResponse(
    userMessage: str,
    chunks: list[dict],
    history: list[dict],
    sessionId: str,
    sessionService,
) -> AsyncGenerator[str, None]:
    contextText = _buildContextText(chunks)
    fullResponse = ""

    try:
        async for token in _streamGemini(userMessage, history, contextText):
            fullResponse += token
            yield f"data: {json.dumps({'type': 'token', 'content': token})}\n\n"

    except Exception:
        fullResponse = ""
        yield f"data: {json.dumps({'type': 'info', 'content': 'Gemini 오류 발생, OpenAI로 전환합니다.'})}\n\n"
        try:
            async for token in _streamOpenAI(userMessage, history, contextText):
                fullResponse += token
                yield f"data: {json.dumps({'type': 'token', 'content': token})}\n\n"
        except Exception as fallbackErr:
            yield f"data: {json.dumps({'type': 'error', 'content': f'응답 생성 실패: {fallbackErr}'})}\n\n"
            yield f"data: {json.dumps({'type': 'done'})}\n\n"
            return

    if fullResponse:
        sessionService.appendMessage(sessionId, "assistant", fullResponse)

    yield f"data: {json.dumps({'type': 'done'})}\n\n"
