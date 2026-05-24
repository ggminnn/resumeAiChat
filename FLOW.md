# FLOW.md — 전체 흐름 완전 해설

---

## 목차

1. [전체 구조도](#1-전체-구조도)
2. [서버 켜는 방법](#2-서버-켜는-방법)
3. [전체 흐름 한눈에 보기](#3-전체-흐름-한눈에-보기)
4. [Airflow 임베딩 파이프라인](#4-airflow-임베딩-파이프라인)
   - 4-1. readResume — 이력서 파일 읽기
   - 4-2. chunkResume — 청크 분할
   - 4-3. embedChunks — OpenAI 임베딩 생성
   - 4-4. storeEmbeddings — pgvector 저장
5. [실시간 Chat Flow](#5-실시간-chat-flow)
   - 5-1. 프론트엔드 요청 전송
   - 5-2. chatRouter — 요청 수신 및 오케스트레이션
   - 5-3. searchService — Redis 캐시 + pgvector 검색
   - 5-4. chatService — Gemini SSE 스트리밍 + OpenAI fallback
   - 5-5. sessionService — Redis 대화 세션 관리
   - 5-6. 프론트엔드 SSE 수신 및 렌더링
6. [파일별 핵심 코드 해설](#6-파일별-핵심-코드-해설)
7. [Redis 키 구조](#7-redis-키-구조)
8. [데이터 흐름 전체 요약](#8-데이터-흐름-전체-요약)
9. [자주 묻는 것들](#9-자주-묻는-것들)
10. [테스트 전략](#10-테스트-전략)

---

## 1. 전체 구조도

```
┌──────────────────────────────────────────────────────────────────────┐
│                         Docker Compose 네트워크                        │
│                                                                      │
│  ┌─────────────────────────────────────────────────────────────────┐ │
│  │                  [A] Airflow 임베딩 파이프라인                     │ │
│  │                   (수동 트리거, 1회성 사전 작업)                    │ │
│  │                                                                 │ │
│  │  resume.md ──► readResume ──► chunkResume ──► embedChunks       │ │
│  │  (이력서 원본)    (파일 읽기)    (500자 청킹)    (OpenAI API)       │ │
│  │                                                    │            │ │
│  │                                              storeEmbeddings    │ │
│  │                                              (psycopg2 INSERT)  │ │
│  └──────────────────────────────────────┬────────────┘            │ │
│                                         │ vector(1536) 저장         │ │
│  ┌──────────────────────────────────────▼─────────────────────┐   │ │
│  │                    PostgreSQL + pgvector                    │   │ │
│  │              resume_chunks (content, embedding)            │◄──┘ │
│  └────────────────────────────────────────────────────────────┘     │
│                          ▲                                           │
│                          │ cosine similarity 검색                    │
│  ┌───────────────────────┴────────────────────────────────────┐     │
│  │                  [B] FastAPI 백엔드                          │     │
│  │                                                            │     │
│  │  chatRouter ──► searchService ──► pgvector 검색             │     │
│  │       │              │                                     │     │
│  │       │         Redis 캐시                                  │     │
│  │       │         (search:{md5})                             │     │
│  │       │                                                    │     │
│  │       └──► chatService ──► Gemini 2.0 Flash (async stream) │     │
│  │       │                        │ 실패 시                    │     │
│  │       │                   OpenAI gpt-4o-mini                │     │
│  │       │                                                    │     │
│  │       └──► sessionService ──► Redis                        │     │
│  │                               (session:{uuid})             │     │
│  └────────────────────────────────────────────────────────────┘     │
│                          ▲ SSE 스트리밍                               │
│                          │                                           │
│  ┌───────────────────────┴────────────────────────────────────┐     │
│  │                  [C] React 프론트엔드                         │     │
│  │                                                            │     │
│  │  ChatPage.jsx                                              │     │
│  │  POST /api/chat ──► ReadableStream ──► 토큰 단위 렌더링      │     │
│  └────────────────────────────────────────────────────────────┘     │
│                                                                      │
└──────────────────────────────────────────────────────────────────────┘

포트 맵
  :3000  React 프론트엔드
  :8000  FastAPI 백엔드
  :8080  Airflow 웹 UI
  :5432  PostgreSQL
  :6379  Redis
```

---

## 2. 서버 켜는 방법

### Step 1 — .env 파일 생성

```bash
cd C:\sideProject\resumeAiChat   # Windows
# 또는
cd /mnt/c/sideProject/resumeAiChat   # WSL

cp .env.example .env
```

`.env` 파일을 열어 API 키를 입력합니다:

```env
OPENAI_API_KEY=sk-...       # OpenAI 임베딩 + fallback용
GEMINI_API_KEY=AI...        # Gemini 스트리밍 답변용
```

### Step 2 — Docker Compose 실행

```bash
docker compose up -d
```

컨테이너 기동 순서:
```
postgres (healthy 확인)
    ↓
redis (healthy 확인)
    ↓
airflow-init (DB 마이그레이션 + admin 계정 생성)
    ↓
airflow-webserver + airflow-scheduler (동시 기동)
backend (postgres + redis healthy 후 기동)
frontend
```

> `docker compose logs -f backend` 로 백엔드 기동 로그 확인 가능

### Step 3 — Airflow DAG 트리거 (이력서 임베딩)

챗봇을 사용하기 전에 반드시 이 단계를 먼저 실행해야 합니다.

1. [http://localhost:8080](http://localhost:8080) 접속
2. 계정: `admin` / `admin`
3. `resume_embedding_pipeline` DAG 찾기
4. 우측 **▶ Trigger DAG** 버튼 클릭
5. 4개 Task가 모두 초록색으로 바뀌면 완료

### Step 4 — 챗봇 사용

[http://localhost:3000](http://localhost:3000) 접속 후 이력서에 대한 질문 입력

### resume.md 업데이트 시

```bash
# 1. backend/data/resume.md 수정
# 2. Airflow에서 DAG 재트리거
# → TRUNCATE 후 재임베딩 자동 처리
```

---

## 3. 전체 흐름 한눈에 보기

시스템은 완전히 독립된 두 개의 흐름으로 구성됩니다.

```
[흐름 A] 임베딩 파이프라인 — Airflow (수동, 1회성)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

resume.md 파일
    │
    ▼  Task 1: readResume
파일 내용 전체 읽기 (UTF-8)
    │ XCom 전달
    ▼  Task 2: chunkResume
500자 단위 청킹 (100자 overlap)
예) "7년간 백엔드..." / "Laravel 기반의..." / ...
    │ XCom 전달 (list[str])
    ▼  Task 3: embedChunks
OpenAI text-embedding-3-small API 호출
각 청크 → 1536차원 float 벡터
    │ XCom 전달 (list[list[float]])
    ▼  Task 4: storeEmbeddings
PostgreSQL resume_chunks 테이블에 저장
(psycopg2 + register_vector + numpy array)


[흐름 B] 실시간 Chat — FastAPI (매 요청마다)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

사용자 입력: "어떤 프로젝트를 했나요?"
    │  POST /api/chat
    ▼
chatRouter.py (FastAPI 엔드포인트)
    ├── searchResumeChunks("어떤 프로젝트를 했나요?")
    │       ├── Redis 캐시 확인 → miss
    │       ├── OpenAI 임베딩 생성 (asyncio.to_thread)
    │       ├── pgvector cosine 검색 (asyncio.to_thread)
    │       └── Redis에 결과 캐싱 (1시간)
    │
    ├── getHistory(sessionId) → Redis에서 대화 히스토리
    ├── appendMessage("user", 질문) → Redis 저장
    │
    └── StreamingResponse(streamChatResponse(...))
            ├── Gemini 2.0 Flash async stream
            │       → 토큰 단위 SSE 전송
            │       (실패 시)
            └── OpenAI gpt-4o-mini async stream
                    → 토큰 단위 SSE 전송
                    → 완성 후 appendMessage("assistant", 전체 답변)

클라이언트 (ChatPage.jsx)
    ├── ReadableStream으로 SSE 수신
    ├── line buffer로 단편화 대응
    └── 토큰 누적 → 화면 실시간 렌더링
```

---

## 4. Airflow 임베딩 파이프라인

파일: `airflow/dags/resumeEmbeddingDag.py`

이 파이프라인은 **실시간 chat flow와 완전히 분리**되어 있습니다.
Airflow는 오직 이 임베딩 작업에만 사용하며, 사용자 요청 처리 중에는 절대 Airflow를 거치지 않습니다.

```
DAG: resume_embedding_pipeline
schedule_interval = None  ← 자동 실행 없음, 수동 트리거만

readResume
    │
    ▼
chunkResume
    │
    ▼
embedChunks
    │
    ▼
storeEmbeddings
```

### 4-1. readResume — 이력서 파일 읽기

```python
RESUME_PATH = "/opt/airflow/data/resume.md"
# docker-compose.yml에서 ./backend/data:/opt/airflow/data:ro 로 마운트

def readResume(**context):
    with open(RESUME_PATH, "r", encoding="utf-8") as f:
        content = f.read()
    context["ti"].xcom_push(key="resumeContent", value=content)
```

- `backend/data/resume.md` 파일을 Docker 볼륨 마운트로 Airflow 컨테이너 내부에서 읽습니다
- XCom(`ti.xcom_push`)으로 다음 Task에 전체 텍스트를 전달합니다

### 4-2. chunkResume — 청크 분할

```python
CHUNK_SIZE = 500   # 한 청크의 최대 글자 수
OVERLAP    = 100   # 이전 청크와 겹치는 글자 수

def chunkResume(**context):
    content = context["ti"].xcom_pull(key="resumeContent", task_ids="readResume")
    chunks = []
    i = 0
    while i < len(content):
        chunk = content[i: i + CHUNK_SIZE]
        if chunk.strip():          # 공백만 있는 청크 제외
            chunks.append(chunk)
        i += CHUNK_SIZE - OVERLAP  # 400자씩 이동
```

**왜 overlap이 필요한가?**

```
원문: "...이커머스 플랫폼 설계를 했습니다. 특히 결제 시스템에서..."

청크 1 (0~500): "...이커머스 플랫폼 설계를 했습니다."
청크 2 (400~900): "플랫폼 설계를 했습니다. 특히 결제 시스템에서..."
                  ←────── 100자 overlap ──────→

→ "결제 시스템"이라는 키워드가 청크 경계에 걸려도
  어느 한 청크에서는 완전한 문맥으로 검색됩니다.
```

### 4-3. embedChunks — OpenAI 임베딩 생성

```python
def embedChunks(**context):
    from openai import OpenAI
    chunks = context["ti"].xcom_pull(key="chunks", task_ids="chunkResume")
    client = OpenAI(api_key=os.environ["OPENAI_API_KEY"])

    embeddings = []
    for chunk in chunks:
        response = client.embeddings.create(
            model="text-embedding-3-small",  # 1536차원, 빠르고 저렴
            input=chunk,
        )
        embeddings.append(response.data[0].embedding)  # list[float] 1536개
```

- `text-embedding-3-small`: 1536차원 벡터, 의미론적 유사도 계산에 최적화
- 청크 수만큼 API를 순차 호출합니다 (보통 10~20회)

### 4-4. storeEmbeddings — pgvector 저장

```python
def storeEmbeddings(**context):
    import psycopg2
    from pgvector.psycopg2 import register_vector
    import numpy as np

    conn = psycopg2.connect(os.environ["RESUME_DB_URL"])
    register_vector(conn)   # numpy array → pgvector 타입 자동 변환 등록

    cur = conn.cursor()
    # 기존 데이터 전체 삭제 (재임베딩 시 중복 방지)
    cur.execute("TRUNCATE TABLE resume_chunks RESTART IDENTITY")

    for chunk, embedding in zip(chunks, embeddings):
        embeddingArray = np.array(embedding, dtype=np.float32)
        cur.execute(
            "INSERT INTO resume_chunks (content, embedding) VALUES (%s, %s)",
            (chunk, embeddingArray),  # f-string 없이 파라미터 바인딩
        )
    conn.commit()
```

- `TRUNCATE ... RESTART IDENTITY`: resume.md 수정 후 재실행 시 기존 데이터를 깨끗하게 지우고 재저장
- `register_vector(conn)`: pgvector Python 패키지의 psycopg2 어댑터 등록. 이걸 해야 numpy array를 `vector` 타입 컬럼에 직접 넣을 수 있습니다

---

## 5. 실시간 Chat Flow

### 5-1. 프론트엔드 요청 전송

파일: `frontend/src/pages/ChatPage.jsx`

```
사용자가 "전송" 클릭 또는 Enter 입력
    │
    ▼
sendMessage() 실행
    │
    ├── 1. 사용자 메시지를 messages 배열에 즉시 추가 (낙관적 UI)
    ├── 2. 빈 assistant 메시지 추가 (isStreaming: true)
    └── 3. POST /api/chat 요청 전송
            body: { sessionId, message }
```

```jsx
// 세션은 컴포넌트 마운트 시 한 번만 생성
useEffect(() => { initSession(); }, []);

const initSession = async () => {
    const res = await fetch(`${API_URL}/api/session`, { method: "POST" });
    const data = await res.json();
    setSessionId(data.sessionId);   // uuid4 저장
};
```

### 5-2. chatRouter — 요청 수신 및 오케스트레이션

파일: `backend/routers/chatRouter.py`

```
POST /api/chat
    │
    ▼  1. sessionId 없으면 새로 생성
    ▼  2. searchResumeChunks(message)  →  관련 이력서 청크 5개
    ▼  3. getHistory(sessionId)         →  지금까지의 대화 내역
    ▼  4. appendMessage("user", ...)   →  사용자 메시지 Redis 저장
    ▼  5. StreamingResponse(generator) →  SSE 응답 시작
```

```python
@router.post("/chat")
async def chat(request: ChatRequest):
    sessionId = request.sessionId or sessionService.createSession()

    # 2, 3번은 병렬로 실행해도 되지만 가독성 위해 순차 처리
    chunks  = await searchResumeChunks(request.message)
    history = sessionService.getHistory(sessionId)
    sessionService.appendMessage(sessionId, "user", request.message)

    return StreamingResponse(
        streamChatResponse(request.message, chunks, history, sessionId, sessionService),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",   # Nginx 리버스 프록시 버퍼링 비활성화
            "X-Session-Id": sessionId,   # 클라이언트가 세션 ID 추적용
        },
    )
```

### 5-3. searchService — Redis 캐시 + pgvector 검색

파일: `backend/services/searchService.py`

```
searchResumeChunks("어떤 프로젝트를 했나요?")
    │
    ▼  Redis 캐시 확인
    │  key: "search:{md5("어떤 프로젝트를 했나요?")}"
    │
    ├── 캐시 HIT  → 캐시 반환 (DB, OpenAI API 호출 없음)
    │
    └── 캐시 MISS
            │
            ▼  asyncio.to_thread(_getEmbedding, query)
            OpenAI API 호출 → 1536차원 float 벡터
            │
            ▼  asyncio.to_thread(_searchChunks, embedding, 5)
            psycopg2로 pgvector cosine 검색
            → 유사 청크 5개 + similarity 점수 반환
            │
            ▼  Redis 저장 (TTL 1시간)
            결과 반환
```

**왜 `asyncio.to_thread()`인가?**

```
FastAPI는 단일 이벤트 루프에서 모든 요청을 처리합니다.
psycopg2는 동기(blocking) 라이브러리입니다.

만약 그냥 호출하면:
    await searchChunks()  ← 이렇게 쓸 수 없음, psycopg2는 async 미지원

만약 동기로 호출하면:
    searchChunks()  ← 이벤트 루프 전체가 블로킹 → 다른 요청 처리 불가

해결:
    await asyncio.to_thread(searchChunks)
    → 스레드 풀에서 psycopg2 실행
    → 이벤트 루프는 블로킹 없이 다른 요청 처리 가능
```

**pgvector cosine 검색 SQL:**

```python
def _searchChunks(queryEmbedding: list[float], topK: int) -> list[dict]:
    conn = psycopg2.connect(DATABASE_URL)
    register_vector(conn)                                    # 어댑터 등록
    embeddingArray = np.array(queryEmbedding, dtype=np.float32)
    cur = conn.cursor()
    cur.execute(
        """
        SELECT content, 1 - (embedding <=> %s::vector) AS similarity
        FROM resume_chunks
        ORDER BY embedding <=> %s::vector   -- <=> : cosine distance
        LIMIT %s
        """,
        (embeddingArray, embeddingArray, topK),
    )
    # similarity = 1 - cosine_distance
    # 1.0 = 완전히 같은 방향 (가장 유사)
    # 0.0 = 직교 (무관)
```

### 5-4. chatService — Gemini SSE 스트리밍 + OpenAI fallback

파일: `backend/services/chatService.py`

```
streamChatResponse(userMessage, chunks, history, sessionId, sessionService)
    │
    ▼  이력서 청크 5개를 하나의 컨텍스트 텍스트로 합치기
    "...StockScreener — Claude AI...\n\n---\n\n...커플재판소..."
    │
    ▼  [시도 1] Gemini 2.0 Flash
    genai.GenerativeModel(
        system_instruction="이력서 정보:\n{contextText}"
    )
    chat.send_message_async(userMessage, stream=True)
    async for chunk in response:
        yield SSE 토큰  ─────────────────────────────► 클라이언트
    │
    │  (Gemini API 실패 / 할당량 초과 / 네트워크 오류)
    ▼  [시도 2] OpenAI gpt-4o-mini fallback
    yield SSE "info: Gemini 오류, OpenAI로 전환합니다."
    client.chat.completions.create(stream=True)
    async for chunk in stream:
        yield SSE 토큰  ─────────────────────────────► 클라이언트
    │
    ▼  스트리밍 완료 후
    sessionService.appendMessage(sessionId, "assistant", fullResponse)
    yield SSE "done"
```

**SSE 이벤트 포맷:**

```
data: {"type": "token",  "content": "StockScreener"}
data: {"type": "token",  "content": "는 Claude"}
data: {"type": "token",  "content": " AI 기반..."}
data: {"type": "info",   "content": "Gemini 오류, OpenAI로 전환합니다."}
data: {"type": "error",  "content": "응답 생성 실패: ..."}
data: {"type": "done"}
```

**Gemini 대화 히스토리 포맷 변환:**

```python
# Redis 저장 형식 → Gemini API 형식으로 변환
# Redis: {"role": "assistant", "content": "..."}
# Gemini: {"role": "model",    "parts": ["..."]}  ← "assistant" 아님!

geminiHistory = [
    {
        "role": "user" if msg["role"] == "user" else "model",
        "parts": [msg["content"]]
    }
    for msg in history
]
chat = model.start_chat(history=geminiHistory)
```

### 5-5. sessionService — Redis 대화 세션 관리

파일: `backend/services/sessionService.py`

```
Redis 키: "session:{uuid4}"
값:  JSON 배열  [
    {"role": "user",      "content": "어떤 프로젝트를 했나요?"},
    {"role": "assistant", "content": "StockScreener, 커플재판소..."},
    {"role": "user",      "content": "기술 스택은 뭔가요?"},
    ...
]
TTL: 3600초 (1시간) — 메시지 추가마다 갱신
```

```
요청이 들어올 때마다:

1. getHistory(sessionId)
   Redis GET → JSON 파싱 → list 반환
   (없으면 빈 배열 [])

2. appendMessage("user", 질문)
   기존 히스토리 조회 → 추가 → Redis SETEX (TTL 갱신)

3. 스트리밍 완료 후 appendMessage("assistant", 전체 답변)
   스트리밍 중에는 저장하지 않고 fullResponse에 누적
   완성된 후 한 번에 저장 → Redis에 중간 상태 남지 않음
```

### 5-6. 프론트엔드 SSE 수신 및 렌더링

파일: `frontend/src/pages/ChatPage.jsx`

```
response.body.getReader() 로 스트림 읽기
    │
    ▼ 청크 수신 (네트워크 단편화 있음)
decoder.decode(value, { stream: true })
    │
    ▼ line buffer — 불완전한 청크 방어
buffer += 수신 텍스트
lines = buffer.split("\n")
buffer = lines.pop()   ← 마지막 불완전 라인 보존
    │
    ▼ 각 라인 파싱
line.startsWith("data: ")  → JSON.parse(line.slice(6))
    │
    ├── type === "token"  → 마지막 메시지에 content 누적
    ├── type === "info"   → 메시지에 info 텍스트 추가
    ├── type === "done"   → isStreaming: false (커서 제거)
    └── type === "error"  → 오류 메시지 표시
```

**왜 EventSource 대신 fetch를 쓰는가?**

```
EventSource — 브라우저 내장 SSE 클라이언트
  ✗ GET 요청만 가능
  ✗ 커스텀 헤더 설정 불가
  ✗ Request body 전송 불가

fetch + ReadableStream
  ✓ POST 요청 가능
  ✓ JSON body 전송 가능 { sessionId, message }
  ✓ SSE 스트림 직접 파싱
```

**line buffer가 필요한 이유:**

```
이상적인 경우:
  수신: "data: {\"type\":\"token\",\"content\":\"안녕\"}\n\n"
  → 한 번에 완전한 이벤트 수신 ✓

실제 네트워크:
  수신 1: "data: {\"type\":\"tok"
  수신 2: "en\",\"content\":\"안"
  수신 3: "녕\"}\n\n"

→ buffer 없이 파싱하면 JSON.parse 오류 발생
→ buffer에 누적하다가 "\n" 로 완전한 라인이 됐을 때 파싱
```

---

## 6. 파일별 핵심 코드 해설

### `docker-compose.yml`

```yaml
# PostgreSQL: pgvector가 포함된 공식 이미지 사용
image: pgvector/pgvector:pg16

# 초기화 스크립트 자동 실행
volumes:
  - ./backend/docker-init.sh:/docker-entrypoint-initdb.d/docker-init.sh

# 헬스체크로 의존 서비스가 준비된 후 실행
healthcheck:
  test: ["CMD", "pg_isready", "-U", "postgres"]
  interval: 5s
  retries: 10

# backend 빌드 컨텍스트를 루트로 — requirements.txt 공유
backend:
  build:
    context: .                        # 루트 디렉토리
    dockerfile: backend/Dockerfile    # requirements.txt COPY 가능

# Airflow 공통 설정 YAML 앵커 (DRY 원칙)
x-airflow-common: &airflow-common
  environment:
    RESUME_DB_URL: postgresql://postgres:postgres@postgres:5432/resumedb
```

### `backend/docker-init.sh`

```bash
# resumedb: pgvector 익스텐션 + 테이블 생성
psql --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE EXTENSION IF NOT EXISTS vector;
    CREATE TABLE IF NOT EXISTS resume_chunks (
        id SERIAL PRIMARY KEY,
        content   TEXT         NOT NULL,
        embedding vector(1536)           -- 1536 = text-embedding-3-small 차원수
    );
EOSQL

# airflowdb: 없을 때만 생성 (멱등성)
# PostgreSQL에 CREATE DATABASE IF NOT EXISTS 구문이 없으므로
# SELECT + \gexec 트릭 사용
psql <<-EOSQL
    SELECT 'CREATE DATABASE airflowdb'
    WHERE NOT EXISTS (
        SELECT FROM pg_database WHERE datname = 'airflowdb'
    )\gexec
EOSQL
```

### `backend/main.py`

```python
app = FastAPI(title="Resume Chatbot API")

# CORS: React 개발 서버(3000포트)만 허용
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000"],
)

# /api 접두사로 모든 chat 엔드포인트 등록
app.include_router(chatRouter, prefix="/api")
# → POST /api/session
# → POST /api/chat
# → GET  /api/session/{sessionId}
# → DEL  /api/session/{sessionId}
```

### `backend/routers/chatRouter.py`

```python
# 모듈 레벨에서 Redis + SessionService 초기화 (싱글턴 패턴)
redisClient   = redisLib.from_url(os.environ.get("REDIS_URL"), decode_responses=True)
sessionService = SessionService(redisClient)

# StreamingResponse: async generator를 text/event-stream으로 전송
return StreamingResponse(
    streamChatResponse(...),
    media_type="text/event-stream",
)
```

### `backend/services/searchService.py`

```python
# Redis 클라이언트: from_url()은 실제 연결을 맺지 않으므로 모듈 레벨 초기화 OK
redisClient = redisLib.from_url(REDIS_URL, decode_responses=True)

# OpenAI 클라이언트: 최신 SDK는 api_key=None 이면 import 시점에 오류 발생
# → lazy 초기화로 호출 시점에만 생성 (테스트 환경에서 import 오류 방지)
def getOpenaiClient() -> OpenAI:
    return OpenAI(api_key=os.environ.get("OPENAI_API_KEY"))

# 동기 함수 1: OpenAI 임베딩 생성
def _getEmbedding(query: str) -> list[float]:
    response = getOpenaiClient().embeddings.create(
        model="text-embedding-3-small",
        input=query,
    )
    return response.data[0].embedding

# 동기 함수 2: psycopg2 + pgvector 검색 (매 호출마다 새 연결)
def _searchChunks(queryEmbedding: list[float], topK: int) -> list[dict]:
    conn = psycopg2.connect(DATABASE_URL)
    try:
        register_vector(conn)
        embeddingArray = np.array(queryEmbedding, dtype=np.float32)
        cur = conn.cursor()
        cur.execute(
            "SELECT content, 1 - (embedding <=> %s::vector) AS similarity "
            "FROM resume_chunks ORDER BY embedding <=> %s::vector LIMIT %s",
            (embeddingArray, embeddingArray, topK),
        )
        return [{"content": r[0], "similarity": float(r[1])} for r in cur.fetchall()]
    finally:
        conn.close()    # with 문 대신 finally로 반드시 닫기

# 비동기 진입점
async def searchResumeChunks(query: str, topK: int = 5) -> list[dict]:
    cacheKey = f"search:{hashlib.md5(query.encode()).hexdigest()}"
    if cached := redisClient.get(cacheKey):
        return json.loads(cached)

    embedding = await asyncio.to_thread(_getEmbedding, query)
    results   = await asyncio.to_thread(_searchChunks, embedding, topK)
    redisClient.setex(cacheKey, 3600, json.dumps(results))
    return results
```

### `backend/services/chatService.py`

```python
# Gemini: 대화 히스토리 포함 async stream
async def _streamGemini(userMessage, history, contextText):
    model = genai.GenerativeModel(
        model_name="gemini-2.0-flash",
        system_instruction=f"이력서 정보:\n{contextText}",
    )
    geminiHistory = [
        {"role": "user" if m["role"] == "user" else "model", "parts": [m["content"]]}
        for m in history
    ]
    chat = model.start_chat(history=geminiHistory)
    response = await chat.send_message_async(userMessage, stream=True)
    async for chunk in response:
        if chunk.text:
            yield chunk.text

# OpenAI fallback: messages 배열로 히스토리 전달
async def _streamOpenAI(userMessage, history, contextText):
    client = AsyncOpenAI(api_key=OPENAI_API_KEY)
    messages = [{"role": "system", "content": f"이력서:\n{contextText}"}]
    messages += [{"role": m["role"], "content": m["content"]} for m in history]
    messages.append({"role": "user", "content": userMessage})
    stream = await client.chat.completions.create(
        model="gpt-4o-mini", messages=messages, stream=True
    )
    async for chunk in stream:
        if chunk.choices[0].delta.content:
            yield chunk.choices[0].delta.content

# 메인 generator: SSE 포맷으로 yield
async def streamChatResponse(userMessage, chunks, history, sessionId, sessionService):
    contextText  = "\n\n---\n\n".join(c["content"] for c in chunks) if chunks else "데이터 없음"
    fullResponse = ""
    try:
        async for token in _streamGemini(userMessage, history, contextText):
            fullResponse += token
            yield f"data: {json.dumps({'type': 'token', 'content': token})}\n\n"
    except Exception:
        fullResponse = ""
        yield f"data: {json.dumps({'type': 'info', 'content': 'Gemini 오류, OpenAI로 전환합니다.'})}\n\n"
        async for token in _streamOpenAI(userMessage, history, contextText):
            fullResponse += token
            yield f"data: {json.dumps({'type': 'token', 'content': token})}\n\n"

    if fullResponse:
        sessionService.appendMessage(sessionId, "assistant", fullResponse)
    yield f"data: {json.dumps({'type': 'done'})}\n\n"
```

### `backend/services/sessionService.py`

```python
class SessionService:
    SESSION_TTL = 3600

    def createSession(self) -> str:
        sessionId = str(uuid.uuid4())
        # setex: 저장 + 만료 시간 동시 설정 (원자적 연산)
        self.redis.setex(f"session:{sessionId}", self.SESSION_TTL, json.dumps([]))
        return sessionId

    def getHistory(self, sessionId: str) -> list[dict]:
        raw = self.redis.get(f"session:{sessionId}")
        if raw:
            # 조회할 때마다 TTL 갱신 (활성 세션 유지)
            self.redis.expire(f"session:{sessionId}", self.SESSION_TTL)
            return json.loads(raw)
        return []

    def appendMessage(self, sessionId: str, role: str, content: str) -> None:
        history = self.getHistory(sessionId)
        history.append({"role": role, "content": content})
        self.redis.setex(f"session:{sessionId}", self.SESSION_TTL, json.dumps(history))
```

### `frontend/src/pages/ChatPage.jsx`

```jsx
// 세션 초기화 (마운트 시 1회)
useEffect(() => { initSession(); }, []);

// 스트리밍 토큰 누적 (불변 업데이트)
const appendStreamingToken = useCallback((token) => {
    setMessages(prev => {
        const updated = [...prev];
        const last = { ...updated[updated.length - 1] };
        last.content += token;
        updated[updated.length - 1] = last;
        return updated;
    });
}, []);

// SSE 수신 핵심 로직
const reader = response.body.getReader();
const decoder = new TextDecoder();
let buffer = "";

while (true) {
    const { done, value } = await reader.read();
    if (done) break;

    buffer += decoder.decode(value, { stream: true });
    const lines = buffer.split("\n");
    buffer = lines.pop() ?? "";   // 불완전 라인 보존

    for (const line of lines) {
        if (!line.startsWith("data: ")) continue;
        const data = JSON.parse(line.slice(6));
        if      (data.type === "token") appendStreamingToken(data.content);
        else if (data.type === "done")  finalizeLastMessage();
        else if (data.type === "error") finalizeLastMessage(`오류: ${data.content}`);
    }
}

// 스트리밍 커서 (isStreaming 동안 깜박임)
{msg.isStreaming && (
    <span className="inline-block w-0.5 h-4 bg-gray-400 animate-pulse" />
)}
```

---

## 7. Redis 키 구조

```
search:{md5(query)}
  ├── 저장: searchService.py - searchResumeChunks()
  ├── 조회: searchService.py - searchResumeChunks() (캐시 hit 시)
  ├── TTL : 3600초 (1시간)
  └── 값  : [{"content": "...", "similarity": 0.91}, ...]

session:{uuid4}
  ├── 생성: sessionService.createSession()
  ├── 조회: sessionService.getHistory()
  ├── 추가: sessionService.appendMessage()
  ├── 삭제: sessionService.clearSession()
  ├── TTL : 3600초 (메시지 추가/조회마다 갱신)
  └── 값  : [{"role": "user"|"assistant", "content": "..."}, ...]
```

---

## 8. 데이터 흐름 전체 요약

```
[임베딩 파이프라인]

backend/data/resume.md
  "7년간 백엔드 개발자로서..."  (전체 2000자+)
      │
      ▼ chunkResume (500자, 100자 overlap)
  청크 1: "7년간 백엔드 개발자로서..."
  청크 2: "개발자로서 서비스 기획부터..."
  청크 3: "Laravel 기반의 금융(BNPL)..."
  ...
      │
      ▼ embedChunks (OpenAI text-embedding-3-small)
  청크 1 → [0.023, -0.041, 0.118, ... ×1536]
  청크 2 → [0.031, -0.028, 0.094, ... ×1536]
  ...
      │
      ▼ storeEmbeddings (psycopg2 + register_vector)
  resume_chunks 테이블:
  id=1 content="7년간 백엔드..."  embedding=[0.023, ...]
  id=2 content="개발자로서..."    embedding=[0.031, ...]


[Chat Flow]

사용자: "어떤 프로젝트를 했나요?"
      │
      ▼ _getEmbedding (OpenAI)
  질문 벡터: [0.019, -0.033, 0.107, ... ×1536]
      │
      ▼ _searchChunks (cosine similarity)
  유사도 순위:
    1위 similarity=0.91  "StockScreener — Claude AI..."
    2위 similarity=0.88  "커플재판소 — AI 기반..."
    3위 similarity=0.85  "PriceComparison — 쇼핑몰..."
    4위 similarity=0.82  "Gemini AI Stream Chat..."
    5위 similarity=0.79  "Whomi — 마이데이터..."
      │
      ▼ Gemini system prompt 구성
  "이력서 정보:
   StockScreener — Claude AI 멀티 에이전트...
   ---
   커플재판소 — AI 기반 자동 판결 시스템...
   ---
   ..."
      │
      ▼ Gemini 2.0 Flash stream
  "StockS" → "creener" → "는" → " Claude" → " AI" → ...
      │ SSE token 이벤트
      ▼
  화면에 실시간 렌더링
```

---

## 9. 자주 묻는 것들

**Q. 챗봇이 "이력서 데이터가 없습니다"라고 하면?**

Airflow DAG을 아직 실행하지 않은 상태입니다.
http://localhost:8080 → `resume_embedding_pipeline` → ▶ Trigger DAG

**Q. Airflow DAG 재실행이 필요한 경우는?**

`backend/data/resume.md` 파일을 수정했을 때만 필요합니다.
`storeEmbeddings`에서 `TRUNCATE` 후 재저장하므로 기존 데이터와 충돌하지 않습니다.

**Q. 같은 질문을 두 번 하면 빠른 이유는?**

첫 번째 질문 시 pgvector 검색 결과가 Redis에 캐싱됩니다.
두 번째 동일 질문은 Redis에서 바로 반환하므로 DB 조회와 OpenAI 임베딩 API 호출이 생략됩니다.

**Q. Gemini API 키가 없으면?**

chatService.py에서 Gemini 호출이 실패하면 자동으로 OpenAI gpt-4o-mini로 fallback됩니다.
다만 `OPENAI_API_KEY`는 임베딩 생성에도 필요하므로 반드시 설정해야 합니다.

**Q. asyncpg를 쓰지 않는 이유는?**

pgvector의 `vector` 타입은 PostgreSQL 커스텀 타입입니다.
asyncpg는 이 커스텀 타입을 기본 지원하지 않아 타입 코덱을 직접 등록해야 하고 버전마다 동작이 달라 불안정합니다.
psycopg2 + pgvector 공식 Python 패키지의 `register_vector(conn)` 조합이 가장 안정적입니다.
동기 함수를 `asyncio.to_thread()`로 래핑해 비동기 이벤트 루프 블로킹 문제를 해결합니다.

---

## 10. 테스트 전략

파일: `backend/tests/`

### 테스트 실행

```bash
cd backend
export $(cat .env | grep -v '^#' | xargs) && .venv/bin/python -m pytest tests/ -v
```

### mock을 사용하는 이유

테스트는 실제 OpenAI API, Gemini API, PostgreSQL, Redis 없이 실행되어야 합니다.
`unittest.mock`으로 외부 의존성을 모두 대체해 CI 환경에서도 API 키나 서비스 기동 없이 단위 테스트가 가능합니다.

| mock 대상 | 교체 방법 | 이유 |
|-----------|----------|------|
| `redisClient` | `patch.object(searchModule, "redisClient")` | Redis 서버 없이 캐시 동작 검증 |
| `getOpenaiClient()` | `patch("services.searchService.getOpenaiClient", return_value=mockClient)` | OpenAI API 키 없이 임베딩 검증 |
| `psycopg2.connect` | `patch("psycopg2.connect", return_value=mockConn)` | DB 연결 없이 SQL 파라미터 검증 |
| `asyncio.to_thread` | `patch.object(asyncio, "to_thread", AsyncMock(...))` | 스레드 실행 없이 캐시 miss 흐름 검증 |
| `_streamGemini` / `_streamOpenAI` | `patch(..., new=fakeAsyncGen)` | LLM API 없이 SSE 포맷·폴백 흐름 검증 |

### test_search.py — pgvector 검색 + Redis 캐시

```
testSearchChunksReturnsContentAndSimilarity
  mock psycopg2.connect → cursor.fetchall 반환값 설정
  → _searchChunks 결과가 {content, similarity} dict 리스트인지 확인

testSearchChunksTopKLimit
  → SQL LIMIT 파라미터에 topK 값이 전달되는지 확인

testCacheHitReturnsCachedData
  mock redisClient.get → 캐시 JSON 반환
  → asyncio.to_thread 미호출 확인 (DB·OpenAI API 스킵)

testCacheMissCallsDbAndStoresResult
  mock redisClient.get → None
  mock asyncio.to_thread → [fakeEmbedding, fakeResults] 순차 반환
  → redisClient.setex 호출 확인 (캐시 저장 검증)
```

### test_chat.py — SSE 스트리밍 + Gemini→OpenAI 폴백

```
testAllSseEventsHaveDataPrefix
  mock _streamGemini → 토큰 2개 yield
  → 모든 이벤트 "data: " 로 시작하는지 확인

testSseTokenAndDoneEventFormat
  → token 이벤트 JSON: {type: "token", content: "..."}
  → 마지막 이벤트 JSON: {type: "done"}

testGeminiFallbackToOpenai
  mock _streamGemini → Exception 발생
  mock _streamOpenAI → 토큰 yield
  → info 이벤트에 "OpenAI로 전환" 포함
  → OpenAI 토큰 이벤트 포함

testGeminiFallbackSavesOpenaiResponse
  → 폴백 응답이 sessionService.appendMessage("assistant", ...) 로 저장되는지 확인
```

### test_embed.py — 임베딩 차원 + 청크 분할 알고리즘

```
testEmbeddingVectorDimension
  mock getOpenaiClient().embeddings.create → 1536차원 벡터 반환
  → len(result) == 1536 확인

testEmbeddingCallsCorrectModel
  → API 호출 시 model="text-embedding-3-small" 전달 확인

testChunkSplitProducesCorrectCount  1200자 → 3청크 (stride=400)
testChunkSplitMaxSizeNotExceeded    각 청크 ≤ 500자
testChunkSplitOverlapContent        인접 청크 100자 공유 확인
testChunkSplitSkipsBlankChunks      공백 전용 청크 제외 확인
testChunkSplitShortContent          500자 미만 → 청크 1개
```
