# Resume Chatbot

이력서 기반 AI 챗봇. 이력서 내용을 pgvector로 검색하고 Gemini/OpenAI로 스트리밍 답변.

## 기술 스택
- **백엔드**: FastAPI + Python 3.11
- **벡터 DB**: PostgreSQL 16 + pgvector (psycopg2-binary, asyncpg 사용 금지)
- **캐시**: Redis 7
- **임베딩**: OpenAI text-embedding-3-small (1536차원)
- **LLM**: Gemini 2.0 Flash → 실패 시 OpenAI gpt-4o-mini fallback
- **파이프라인**: Apache Airflow 2.10 (ingestion 전용, chat flow에 사용 금지)
- **프론트**: React 18 + Vite + Tailwind CSS 3
- **컨테이너**: Docker Compose

## 아키텍처

```
사용자 질문
  → Redis 캐시 확인 (search:{md5(query)})
  → cache miss: pgvector cosine similarity 검색 (asyncio.to_thread)
  → 이력서 청크 + 대화 히스토리 → Gemini SSE 스트리밍
  → 실패 시 OpenAI fallback
  → 전체 응답 → Redis 세션 저장 (session:{uuid})
```

## 핵심 설계 원칙
- **psycopg2 전용**: asyncpg, SQLAlchemy async engine 사용 금지
- **벡터 타입**: pgvector.psycopg2.register_vector + numpy array 사용
- **f-string vector literal 금지**: `%s::vector` 파라미터 바인딩 사용
- **blocking DB 작업**: asyncio.to_thread()로 래핑
- **OpenAI lazy 초기화**: 모듈 로드 시 `OpenAI(...)` 직접 호출 금지 → `getOpenaiClient()` 함수로 호출 시점에 생성 (테스트 시 import 오류 방지)

## 서비스 포트
| 서비스 | 포트 |
|--------|------|
| FastAPI | 8000 |
| React | 3000 |
| Airflow | 8080 |
| PostgreSQL | 5432 |
| Redis | 6379 |

## 시작하기

```bash
# 1. 환경 변수 설정
cp .env.example .env
# .env에 OPENAI_API_KEY, GEMINI_API_KEY 입력

# 2. 컨테이너 실행
docker-compose up -d

# 3. Airflow에서 이력서 임베딩 실행
# http://localhost:8080 (admin/admin)
# resume_embedding_pipeline DAG → Trigger DAG

# 4. 챗봇 사용
# http://localhost:3000
```

## Airflow DAG
- **dag_id**: `resume_embedding_pipeline`
- **schedule**: 수동 트리거 (`schedule_interval=None`)
- **데이터 소스**: `backend/data/resume.md` → `/opt/airflow/data/resume.md` (볼륨 마운트)
- **청크 설정**: 500자 단위, 100자 오버랩
- resume.md 수정 후 DAG 재실행으로 재임베딩

## API 엔드포인트
```
POST /api/session              # 새 세션 생성 → {sessionId}
GET  /api/session/{sessionId}  # 대화 히스토리 조회
DEL  /api/session/{sessionId}  # 세션 삭제
POST /api/chat                 # 메시지 전송 (SSE 스트리밍)
  body: {sessionId?, message}
  stream: data: {"type": "token"|"info"|"error"|"done", "content": "..."}
GET  /health                   # 헬스체크
```

## Redis 키 구조
- `search:{md5(query)}` — 검색 결과 캐시 (TTL 1시간)
- `session:{uuid}` — 대화 히스토리 (TTL 1시간, 메시지마다 갱신)

## 테스트

### 실행 방법

```bash
cd backend
# 가상환경이 없으면 먼저 생성
uv venv .venv && uv pip install -r ../requirements.txt --python .venv/bin/python

# 환경 변수 로드 후 실행
export $(cat .env | grep -v '^#' | xargs) && .venv/bin/python -m pytest tests/ -v
```

### 테스트 파일 구조

```
backend/tests/
├── conftest.py      # sys.path에 backend/ 추가
├── test_search.py   # pgvector 검색 결과, Redis 캐시 hit/miss
├── test_chat.py     # SSE 스트리밍 형식, Gemini→OpenAI 폴백
└── test_embed.py    # 임베딩 1536차원, 청크 분할 로직
```

| 파일 | 테스트 대상 | 주요 검증 |
|------|------------|----------|
| `test_search.py` | `searchService.py` | 캐시 hit 시 DB 미호출 / miss 시 Redis setex 호출 확인 |
| `test_chat.py` | `chatService.py` | 모든 SSE 이벤트 `data: ` 접두어 / Gemini 실패 → OpenAI 폴백 |
| `test_embed.py` | `_getEmbedding`, 청크 알고리즘 | 1536차원 반환 / 500자 단위·100자 overlap |

모든 테스트는 `unittest.mock`으로 외부 의존성(OpenAI API, Gemini API, PostgreSQL, Redis)을 대체하여 실제 서비스 없이 실행됩니다.

## camelCase 규칙
변수명·함수명 모두 camelCase 사용 (파일명 포함).
