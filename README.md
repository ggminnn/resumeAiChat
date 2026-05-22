# 이력서 AI 챗봇

> 이력서를 pgvector로 임베딩하고, Gemini API의 SSE 스트리밍으로 실시간 답변하는 RAG 기반 AI 챗봇

## 기술 스택

| 레이어 | 기술 |
|--------|------|
| **백엔드** | FastAPI · Python 3.11 |
| **벡터 DB** | PostgreSQL 16 + pgvector |
| **DB 드라이버** | psycopg2-binary + asyncio.to_thread() |
| **캐시** | Redis 7 |
| **임베딩** | OpenAI text-embedding-3-small (1536차원) |
| **LLM** | Gemini 2.0 Flash → OpenAI gpt-4o-mini fallback |
| **스트리밍** | SSE (Server-Sent Events) |
| **임베딩 파이프라인** | Apache Airflow 2.10 |
| **프론트엔드** | React 18 · Vite · Tailwind CSS |
| **인프라** | Docker Compose |

---

## 아키텍처

```
┌─────────────────────────────────────────────────────────┐
│                   Airflow (임베딩 파이프라인)              │
│                                                         │
│  resume.md → 청크 분할(500자/100자 overlap)              │
│           → OpenAI 임베딩 생성                           │
│           → pgvector 저장                               │
└─────────────────────────────────────────────────────────┘
                          ↓ (1회성 사전 작업)

┌─────────────────────────────────────────────────────────┐
│                    실시간 Chat Flow                       │
│                                                         │
│  사용자 질문                                              │
│     ↓                                                   │
│  Redis 캐시 확인 (search:{md5(query)})                   │
│     ↓ cache miss                                        │
│  pgvector cosine similarity 검색                        │
│  (psycopg2 동기 함수 → asyncio.to_thread 래핑)           │
│     ↓                                                   │
│  이력서 청크 + 대화 히스토리 → Gemini 컨텍스트             │
│     ↓                                                   │
│  SSE 스트리밍 실시간 응답                                 │
│     ↓ Gemini 실패 시                                     │
│  OpenAI gpt-4o-mini fallback                            │
│     ↓                                                   │
│  전체 응답 → Redis 세션 저장 (session:{uuid})             │
└─────────────────────────────────────────────────────────┘
```

---

## 실행 방법

### 1. 환경 변수 설정

```bash
cp .env.example .env
```

`.env` 파일에 API 키를 입력합니다:

```env
OPENAI_API_KEY=sk-...
GEMINI_API_KEY=AI...
```

### 2. 컨테이너 실행

```bash
docker compose up -d
```

최초 실행 시 PostgreSQL 초기화(`pgvector` 익스텐션 설치, 테이블 생성)와 Airflow 설정이 자동으로 진행됩니다.

### 3. 이력서 임베딩 실행 (Airflow DAG 트리거)

Airflow 웹 UI에 접속합니다: [http://localhost:8080](http://localhost:8080)

- 계정: `admin` / `admin`
- `resume_embedding_pipeline` DAG → **▶ Trigger DAG** 클릭

4개 Task가 순서대로 실행됩니다:

```
readResume → chunkResume → embedChunks → storeEmbeddings
```

### 4. 챗봇 사용

[http://localhost:3000](http://localhost:3000)

---

## 서비스 포트

| 서비스 | URL |
|--------|-----|
| 챗봇 프론트엔드 | http://localhost:3000 |
| FastAPI 백엔드 | http://localhost:8000 |
| Airflow 웹 UI | http://localhost:8080 |
| PostgreSQL | localhost:5432 |
| Redis | localhost:6379 |

---

## 폴더 구조

```
resumeAiChat/
├── backend/
│   ├── main.py                  # FastAPI 앱 진입점
│   ├── routers/
│   │   └── chatRouter.py        # /api/session, /api/chat 엔드포인트
│   ├── services/
│   │   ├── searchService.py     # pgvector 검색 + Redis 캐싱
│   │   ├── chatService.py       # Gemini SSE 스트리밍 + OpenAI fallback
│   │   └── sessionService.py    # Redis 대화 세션 관리
│   ├── data/
│   │   └── resume.md            # 이력서 원본 (Airflow가 읽어 임베딩)
│   ├── docker-init.sh           # PostgreSQL 초기화 스크립트
│   └── Dockerfile
├── airflow/
│   ├── dags/
│   │   └── resumeEmbeddingDag.py  # 4-Task 임베딩 파이프라인 DAG
│   └── Dockerfile
├── frontend/
│   └── src/
│       └── pages/
│           └── ChatPage.jsx     # 채팅 UI (SSE 스트리밍 처리)
├── docker-compose.yml
├── requirements.txt
└── .env.example
```

---

## 핵심 설계 결정 — Troubleshooting

### asyncpg + pgvector 타입 충돌 → psycopg2로 전환

`asyncpg`는 PostgreSQL 커스텀 타입(pgvector의 `vector`)을 기본적으로 인식하지 못합니다.
벡터 데이터를 삽입·조회할 때 타입 변환 오류가 발생했고, 타입 코덱을 직접 등록하는 방법도 있지만 버전 호환 이슈가 잦았습니다.

**해결 방법**: `psycopg2-binary` + `pgvector` 패키지의 공식 어댑터를 사용합니다.
`register_vector(conn)` 한 줄로 numpy array를 pgvector 타입으로 자동 변환하며, 동기 함수를 `asyncio.to_thread()`로 래핑해 FastAPI의 비동기 이벤트 루프를 블로킹하지 않습니다.

```python
# searchService.py 핵심 패턴
def _searchChunks(queryEmbedding: list[float], topK: int) -> list[dict]:
    conn = psycopg2.connect(DATABASE_URL)
    register_vector(conn)                              # pgvector 타입 어댑터 등록
    embeddingArray = np.array(queryEmbedding, dtype=np.float32)
    cur.execute(
        "SELECT content, 1 - (embedding <=> %s::vector) AS similarity "
        "FROM resume_chunks ORDER BY embedding <=> %s::vector LIMIT %s",
        (embeddingArray, embeddingArray, topK),        # f-string 없이 파라미터 바인딩
    )

# FastAPI 비동기 엔드포인트에서 호출
results = await asyncio.to_thread(_searchChunks, embedding, topK)
```

---

## resume.md 업데이트 방법

`backend/data/resume.md` 파일을 수정한 뒤, Airflow에서 `resume_embedding_pipeline` DAG를 재실행하면 기존 임베딩이 삭제되고 새 내용으로 재임베딩됩니다.
