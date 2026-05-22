kwon951214@naver.com | github.com/ggminnn

---

7년간 백엔드 개발자로서 서비스 기획부터 설계, 운영까지 전체 사이클을 경험했습니다. **Laravel 기반의 금융(BNPL), 이커머스, 광고 플랫폼 등 다양한 도메인에서 데이터로 비즈니스 로직을 구조화하는 작업**을 해왔습니다.

최근에는 **Python과 Gemini API**를 활용한 LLM 서비스 개발에 집중하고 있습니다. 단순한 API 호출을 넘어 **FastAPI와 Docker를** 활용해 실제 서비스에서 LLM 응답 속도를 최적화하고 안정적으로 운영하는 구조를 만드는 것에 관심이 있습니다.

## git

- github.com/ggminnn/coupleTrial
- github.com/ggminnn/priceComparison
- github.com/ggminnn/stockScreener
- github.com/ggminnn/geminiAiChat

## Study

- 커플 재판소: LangGraph + pgvector + WebSocket 풀스택 AI 서비스
- 쇼핑몰 별 최저가 검색 프로그램: Playwright + 네이버 API 크롤링
- 멀티 에이전트 시스템 구축하기
- Gemini: 실시간 AI 채팅 스트리밍 구현

# Introduction

**7년 차 백엔드 개발자 | 비즈니스 로직 시스템 설계**

비즈니스의 지속 가능성은 견고한 아키텍처와 효율적인 개발 프로세스에서 시작됩니다.
7년간 다져온 백엔드 설계와 Claude Code 등 AI 기반 워크플로우 최적화 경험을 더해 복잡한 비즈니스 요구사항을 가장 빠르고 안정적인 시스템으로 구현해 냅니다. 운영 효율과 기술적 확장성을 동시에 해결하는 설계를 추구합니다.

# Skill & History

| 분류 | 기술 |
| --- | --- |
| **Back-end** | Python (FastAPI), PHP (Laravel), Node.js |
| **AI / LLM** | Claude API · 멀티 에이전트 오케스트레이터 패턴 · Claude Code CLI · CLAUDE.md 프롬프트 설계 · Gemini Pro/Flash · OpenAI API |
| **Python 생태계** | asyncio · pydantic-settings · asyncpg · APScheduler · FinanceDataReader |
| **Infra / DB** | Docker & Docker Compose · AWS (EC2 · RDS · S3 · CloudFront · ALB · Route 53 · VPC) · PostgreSQL · MySQL · Redis |
| **Domain** | Fintech (BNPL) · E-commerce · Ad-tech · SaaS |
| **기타** | 정보처리기사 (2019.08) · 소프트웨어 스타트업 창업 및 운영 (대학 재학 중) |
| | 야구 타격 관리 웹: 실질적인 사용자 피드백 기반의 서비스 고도화 경험 |
| | 유튜브 데이터 분석 앱: 데이터 가공 및 시각화 프로세스 경험 |

# Project

## StockScreener — Claude AI 멀티 에이전트 한국 주식 자동 분석 시스템

> 개인 프로젝트 | Python · FastAPI · Claude API · FinanceDataReader · PostgreSQL · Telegram Bot API

매일 오전 9:30, **Claude AI 오케스트레이터가 4개의 전문 에이전트를 병렬로 지휘**하여 KOSPI/KOSDAQ 종목을 자동 분석하고 텔레그램으로 리포트를 발송하는 자동화 시스템.

**Claude Code + Python으로 이렇게 만들었습니다**

- **Claude Code CLI 활용**: `CLAUDE.md`에 프로젝트 스펙·코딩 컨벤션(camelCase)·에이전트 역할을 문서화하여 세션이 바뀌어도 Claude Code가 일관된 구조로 코드를 생성하도록 설계
- **커스텀 슬래시 명령어**: `.claude/commands/`에 `/project:review`, `/project:addAgent` 등을 정의하여 반복 작업 자동화
- **Gemini API 코드 리뷰 파이프라인**: `services/geminiReview.py`로 커밋 전 자동 코드 리뷰, 1인 개발 환경에서 코드 품질 관리

**멀티 에이전트 아키텍처**

```
[APScheduler - 매일 09:30 KST]
        ↓
Orchestrator (runOrchestration)
        ↓
asyncio.gather() — 4개 에이전트 병렬 실행
  ┌──────────────────────────────────┐
  │          │           │           │
screener  chart      news       volume
Agent     Agent      Agent      Agent
(재무)    (추세)     (뉴스감성)  (거래량)
  └──────────────────────────────────┘
        ↓
  dbAgent → PostgreSQL 저장
        ↓
  reportAgent → 텔레그램 발송
```

```python
# 오케스트레이터 핵심 코드
financialComment, trendComment, newsComment, volumeComment = await asyncio.gather(
    screenerAgent.run(df),
    chartAgent.run(df),
    newsAgent.run(df),
    volumeAgent.run(df),
)
```

**Key Accomplishments**

- **LLM 멀티 에이전트 아키텍처 설계**: 단일 에이전트 MVP → 오케스트레이터 패턴으로 리팩토링, 4개 에이전트 병렬 실행으로 분석 응답 시간 최소화
- **단계적 시스템 고도화**: 단일 에이전트 → 오케스트레이터 패턴 → 에이전트 4개 확장까지 3단계 점진적 설계 발전
- **Python 비동기 파이프라인**: asyncpg 커넥션 풀링으로 PostgreSQL 비동기 저장, pydantic-settings로 환경변수 타입 안전 관리
- **실시간 데이터 수집**: FinanceDataReader + 네이버 증권 API로 종목 데이터 수집, Claude API로 감성 분석

**Technical Challenges & Solutions**

- **Challenge**: 다수 에이전트 병렬 실행 시 응답 취합 및 데이터 일관성 유지
  - **Solution**: 오케스트레이터 패턴 + `asyncio.gather()` 도입, 타입 힌트 기반 반환값 엄격 관리로 데이터 정합성 확보
- **Challenge**: Laravel 설계 경험을 Python 비동기 환경으로 전환
  - **Solution**: Laravel Service 클래스 패턴을 FastAPI 비동기 구조에 대응시켜 설계, camelCase 컨벤션 통일 및 타입 힌트 전수 적용

---

## 커플재판소 — AI 기반 자동 판결 시스템

> 개인 프로젝트 | Python · FastAPI · LangGraph · LangChain · OpenAI GPT-4o · pgvector · WebSocket · React · Docker

**연인 간의 사건/분쟁을 AI가 공정하게 판결해주는 엔드-투-엔드 SaaS 플랫폼**

원고와 피고가 자신의 주장을 입력하면 OpenAI GPT-4o 기반 AI 판사가 감정 분석부터 판결, 잘못 비율, 화해 미션까지 자동으로 제시하는 풀스택 서비스입니다. 판결 진행 상태는 WebSocket으로 실시간 전송하고, pgvector 유사 판례 검색으로 일관성 있는 판결 생성 및 이메일 자동 발송까지 전체 사이클이 자동으로 처리됩니다.

**Key Accomplishments**

- **LangGraph 판결 파이프라인**: 5개 노드를 그래프 구조로 연결, 각 노드 독립 테스트 가능하고 확장 용이
- **Tool Use 에이전틱 패턴**: 판결 노드에서 GPT-4o가 스스로 유사 판례 검색 도구 호출 여부 판단
- **WebSocket 실시간 진행 상태**: TrialProgressManager 싱글턴으로 판결 각 단계 실시간 전송, WS 실패 시 폴링 폴백
- **RAG + pgvector**: 판결문 벡터화 후 코사인 유사도로 유사 판례 검색, 싸움 유형 자동 분류
- **판사 스타일 동적 프롬프트**: prompts/ 폴더에 스타일별 프롬프트 파일 분리, 런타임에 judge_style로 선택
- **AI 모더레이션**: 단순 키워드 필터가 아닌 GPT-4o 맥락 기반 욕설·비방 판단
- **풀스택 구현**: FastAPI 백엔드 + React 프론트엔드(Recharts 통계 차트) + Docker Compose

**Technical Challenges & Solutions**

- **Challenge**: 판결 파이프라인(30~60초)이 API 응답을 블로킹하는 문제
  - **Solution**: `asyncio.create_task()`로 백그라운드 실행, WebSocket으로 진행 상태 실시간 전송, WS 실패 시 폴링 자동 전환
- **Challenge**: 유사 판례를 키워드가 아닌 의미 기반으로 검색
  - **Solution**: pgvector + OpenAI `text-embedding-3-small`로 벡터 유사도 검색, 통계 싸움 유형 분류에도 동일하게 활용

**Technical Stack**

- **Backend**: FastAPI, LangGraph, LangChain, SQLAlchemy (async), WebSocket
- **AI**: OpenAI GPT-4o, text-embedding-3-small, Tool Use, 프롬프트 파일 분리 관리
- **Database**: PostgreSQL + pgvector
- **Frontend**: React 18, Recharts, Tailwind CSS, Vite
- **Infrastructure**: Docker Compose

---

## PriceComparison — 쇼핑몰 별 최저가 검색 프로그램

> 개인 프로젝트 | Python · FastAPI · Playwright · 네이버 쇼핑 검색 API · httpx

사용자가 검색어를 입력하면 네이버쇼핑과 11번가를 **동시에** 검색하여 상품명·판매가·리뷰수를 수집하고 가격 오름차순으로 정렬해 최저가를 한눈에 파악하는 자동화 프로그램.

**Claude Code + Python으로 이렇게 만들었습니다**

- **Claude Code CLI 활용**: CLAUDE.md로 프로젝트 스펙·크롤러 역할·camelCase 컨벤션 문서화, 세션 간 일관된 코드 생성 확보
- **트러블슈팅 주도**: 빈 결과 배열 → DOM 진단 요청 → CAPTCHA 감지 → 공식 API 전환까지 단계별 프롬프트로 문제 해결
- **asyncio.gather() 병렬 크롤링**: 두 쇼핑몰 동시 검색으로 응답 시간 최소화
- **웹 UI 구현**: Vanilla JS + FastAPI Static Files로 검색 결과 테이블 렌더링, 쇼핑몰별 색상 구분·최저가 뱃지·상품 페이지 링크 제공

**멀티 크롤러 아키텍처**

```
GET /search?query=에어팟
        ↓
searchService.py
        ↓
asyncio.gather() — 2개 크롤러 병렬 실행
  ┌──────────────────────────┐
  │                          │
naverCrawler             elevenCrawler
(httpx + 네이버 API)     (Playwright)
~1초                     ~5~10초
  └──────────────────────────┘
        ↓
  가격 오름차순 정렬 → JSON 반환
```

**Key Accomplishments**

- **CAPTCHA 우회 전략**: Playwright로 네이버 크롤링 시 CAPTCHA 차단 → 공식 쇼핑 검색 API + httpx로 전환, 안정성 확보
- **asyncio 이벤트 루프 충돌 해결**: `async_playwright`가 uvicorn 루프와 충돌 → `sync_playwright + asyncio.to_thread()`로 별도 스레드 실행
- **CSS 셀렉터 내성 설계**: Next.js CSS Modules 해시 suffix 변경에 대응하여 `[class*='...']` 포함 셀렉터 적용
- **어뷰징 상품 필터링**: `price >= 100` 조건으로 10원짜리 어뷰징 상품 자동 제거
- **풀스택 구현**: 백엔드 API와 함께 Vanilla JS 검색 UI 구현

**Technical Challenges & Solutions**

- **Challenge**: 네이버 헤드리스 브라우저 CAPTCHA 차단
  - **Solution**: 공식 네이버 쇼핑 검색 API + httpx 비동기 호출로 전환

---

## Gemini AI Stream Chat — 지능형 실시간 대화 플랫폼

> 개인 프로젝트 | Python · FastAPI · Gemini API · PostgreSQL · Docker

FastAPI와 SSE(Server-Sent Events)를 결합하여 LLM 응답을 실시간으로 스트리밍하는 대화 플랫폼.

**Key Accomplishments**

- **비동기 스트리밍 아키텍처**: FastAPI + SSE로 LLM 응답 실시간 전달, Stream Generator 방식으로 사용
- **컨테이너 기반 인프라**: Docker Compose로 App·DB 전체 컨테이너화, 환경 독립적 배포 환경 구축
- **대화 컨텍스트 관리**: SQLAlchemy + PostgreSQL로 유저별 대화 이력 구조화, 최적 컨텍스트 윈도우 유지 로직 설계

**Technical Stack**

- **Infrastructure**: Docker, Docker Compose
- **Language/Framework**: Python 3.10+, FastAPI, SQLAlchemy
- **AI Model**: Google Gemini Pro/Flash API
- **Database**: PostgreSQL (Dockerized)

**Technical Challenges & Solutions**

- **Challenge**: 대규모 텍스트 생성 시 발생하는 응답 지연(Latency) 문제
  - **Solution**: Stream Generator 방식 도입으로 모델이 생성하는 답변을 실시간으로 클라이언트에 전달
- **Challenge**: 로컬 개발 환경과 실제 운영 환경 간의 이질성 해결
  - **Solution**: Docker Compose로 데이터베이스와 애플리케이션 환경을 코드 기반으로 관리, `docker-compose up` 명령만으로 동일한 서비스 가동
- **Challenge**: API 할당량 제한 및 불규칙한 모델 응답 실패 대응
  - **Solution**: 비동기(async/await) 기반 재시도(Retry) 로직과 Fallback 메시지 처리 시스템 구축

---

## Whomi — 마이데이터 기반 광고 & 데이터 매칭 리워드 플랫폼

> 핵심 비즈니스: 사용자 데이터를 자산화하여 광고주와 매칭하고 그에 따른 보상을 지급하는 복합 비즈니스 아키텍처 구축

**Key Accomplishments**

- **비즈니스 도메인 전 과정(E2E) 설계**: 데이터 수집부터 익명화, 광고 매칭, 정산(리워드)에 이르는 핵심 파이프라인 아키텍처 설계 주도
- **고가용성 광고 엔진 구축**: 타겟형(개인화)과 모집형(참여형) 광고 로직을 분리 설계하여 비즈니스 유연성 및 시스템 확장성 확보
- **크로스 플랫폼 효율성 최적화**: Flutter 웹뷰 환경을 고려한 Vue.js 공통 모듈 설계로 프론트엔드 생산성 및 코드 재사용성 극대화
- **AWS 풀스택 인프라 설계 및 운영**: VPC public/private subnet 분리로 보안 아키텍처 구성, ALB로 트래픽 분산 및 고가용성 확보
- **S3 + CloudFront CDN 구성**: 프로젝트별 폴더 구조 설계로 이미지 자산 관리 체계화, CDN 적용으로 전송 속도 최적화
- **Route 53 도메인 관리 및 RDS 운영**: DNS 설정 및 도메인 연결, RDS 스토리지 용량 조정 및 DB 안정성 유지

**Technical Stack**

- **Backend**: PHP 8.2, Laravel 11, RESTful API
- **Frontend**: Vue.js, Javascript (Flutter Webview 대응)
- **Infrastructure**: AWS (EC2 · RDS · S3 · CloudFront · ALB · Route 53 · VPC), CI/CD

**Technical Challenges & Solutions**

- **Challenge**: 복잡한 광고주/사용자 요구사항에 따른 시스템 복잡도 증가
  - **Solution**: B2C(사용자), B2B(광고주), Admin(운영자) 시스템 간의 데이터 흐름을 철저히 분리하고, 역할 기반 권한 제어(RBAC)를 통해 유지보수성과 운영 효율성을 동시에 확보
- **Challenge**: 마이데이터 기반의 데이터 정합성 및 보안 확보
  - **Solution**: 데이터 익명화 단계에서 발생할 수 있는 데이터 손실을 방지하기 위해 엄격한 데이터 유효성 검사 로직을 구축하고, 비즈니스 흐름을 기준으로 데이터 상태 머신을 설계하여 무결성을 유지

- 서비스 링크: whomi.ai

---

## LaterForce — BNPL 채권 유동화 기반 SaaS 플랫폼

> 핵심 비즈니스: 캐피탈사와 연동하여 B2B/B2C 사용자가 분납(BNPL) 서비스를 이용할 수 있도록 지원하는 채권 관리 및 유동화 시스템 구축

**Key Accomplishments**

- **금융 비즈니스 도메인 설계**: 결제, 분납, 채권 발생, 정산으로 이어지는 BNPL 핵심 프로세스의 백엔드 아키텍처 설계 및 구현
- **SaaS 기반 관리 플랫폼 구축**: B2B 파트너사와 B2C 사용자 관점을 분리하여 다각도의 권한 관리 및 정산 흐름을 수용하는 멀티 테넌트 구조 설계
- **운영 자동화 및 통계 시스템**: 채권 상태, 결제 이력, 연체 현황을 실시간으로 추적하고 관리할 수 있는 통계 모듈 및 어드민 기능 개발

**Technical Stack**

- **Backend**: PHP, Laravel, RESTful API
- **Frontend**: React, Javascript
- **Domain**: Fintech, BNPL, SaaS

**Technical Challenges & Solutions**

- **Challenge**: 금융 트랜잭션의 엄격한 데이터 정합성 유지
  - **Solution**: 정기결제와 연체 발생 시 데이터 누락을 방지하기 위해 비즈니스 상태 머신을 도입, 채권 유동화 단계별로 무결성을 검증하는 로직 강화
- **Challenge**: 파트너사별 독립적인 운영 환경 제공
  - **Solution**: 멀티 테넌트 관점에서 시스템 구조를 설계하여, 각 B2B 파트너가 독립적으로 권한을 관리하고 정산 데이터를 확인할 수 있도록 운영 효율성 향상

- 서비스 링크: lomad.co.kr, bnpl.lomad.co.kr, liche.co.kr

---

## 블로그페이 — 멀티 테넌트 기반 임대형 쇼핑몰 플랫폼

> 핵심 비즈니스: 수만 명의 판매자가 독립적으로 상점을 운영하고, 상품 등록부터 결제/정산까지 전 과정을 관리할 수 있는 대규모 이커머스 SaaS 구축

**Key Accomplishments**

- **이커머스 풀 사이클(End-to-End) 아키텍처 설계**: 상품 관리, 주문/결제, 배송, 정산, 통계에 이르는 쇼핑몰의 핵심 도메인 전반을 설계 및 개발
- **멀티 테넌트(Multi-tenant) 최적화**: 수많은 입점사가 독립적인 환경에서 운영될 수 있도록 판매자/관리자/슈퍼어드민 간의 역할 기반 책임과 권한(RBAC) 구조 설계
- **대용량 트랜잭션 대응 및 시스템 고도화**: 운영 중 발생하는 대량의 주문·매출 데이터를 안정적으로 처리하기 위한 DB 스키마 최적화 및 리팩토링 주도

**Technical Stack**

- **Backend**: PHP (Laravel, Lumen), Nginx, Linux
- **Database**: MySQL, MongoDB, Redis
- **Frontend**: JavaScript, JQuery, HTML/CSS

**Technical Challenges & Solutions**

- **Challenge**: 서비스 성장에 따른 데이터 병목 및 운영 안정성 이슈
  - **Solution**: 접속 차단 및 정교한 유저 관리 시스템을 직접 개발하여 비정상 접근에 대응하고, 비즈니스 흐름을 분석하여 쿼리 최적화 및 코드 리팩토링을 통해 시스템 가용성 확보
- **Challenge**: 다양한 외부 채널과의 연동 및 데이터 동기화
  - **Solution**: 웹/앱 통합 API 설계 및 외부 서비스 연동 API를 개발하고, Push 알림 시스템을 구축하여 사용자와 판매자 간의 실시간 비즈니스 인터랙션 강화

- 서비스 링크: blogpay.co.kr, linkstory.co.kr

---

## Junior Developer History

**[휴레이] Back-end Developer (2019.10 - 2020.02)**

> 공급사-소비자 매칭 기반의 폐쇄형 쇼핑몰 플랫폼 개발

- **수수료 기반 정산 시스템**: 공급사와 소비자 간의 복잡한 거래 구조를 반영한 결제 시스템 연동 및 수수료 정산 로직 구현
- **데이터 시각화 및 최적화**: 대량의 주문 데이터를 기반으로 한 공급사/소비자 통계 시스템을 구축하고, 쿼리 최적화를 통해 통계 조회 성능 개선 주도

**[그라픽] Back-end Developer (2019.07 - 2020.02)**

> 해외 쇼핑몰 플랫폼 및 폐쇄형 이커머스 솔루션 개발

- **이커머스 핵심 기능 구현**: 소셜 로그인(LINE) API 연동 및 해외 결제 시스템 구축을 통한 글로벌 서비스 대응
- **운영 효율화 시스템 개발**: 공급사/소비자 통계 시스템 설계 및 데이터 조회 성능 개선 주도
- **사내 인프라 개선**: Agile 프로세스 기반의 서버 세팅 및 사내 예약 시스템 자체 개발을 통한 업무 환경 최적화
