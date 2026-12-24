# cca-server

# 코인 시세 수집 및 알림 서버

## 1. 프로젝트 소개

Python 기반의 암호화폐 시세 수집 및 알림 서버입니다.

FastAPI를 통해 시세 및 캔들 데이터를 제공하고, 여러 서버에 거래소 데이터 수집 작업을 분산하여 처리합니다.

Redis를 이용해 서버 간 수집 상태와 캔들 데이터를 공유하며, Firebase Cloud Messaging(FCM)을 통해 사용자에게 가격 알림을 전송합니다.

## 2. 주요 기능

- 여러 서버를 활용한 거래소 데이터 수집 분산 처리
- 거래소별 캔들 데이터 수집
- Redis를 이용한 서버 간 데이터 공유
- 서버별 수집 시작 및 완료 시간 관리
- 서버 간 수집 작업 동기화
- 거래소별 수집 상태 및 오류 관리
- FastAPI 기반 데이터 조회 API 제공
- 사용자 가격 알림 구독 관리
- 목표 가격 도달 시 푸시 알림 전송
- 알림 구독 만료 전 사전 알림
- Firebase Firestore를 통한 사용자 정보 및 FCM 토큰 조회

## 3. 사용 기술

- Python
- FastAPI
- Redis
- Firebase Admin SDK
- Google Cloud Firestore
- Firebase Cloud Messaging(FCM)
- Uvicorn
- Aiohttp
- Asyncio

## 4. 서버 분산 운영 구조

서버 포트를 기준으로 서버 그룹 ID를 구분합니다.

| 서버 | 기본 포트 | 참조 서버 |
|---|---:|---|
| 서버 1 | 8080 | 서버 3 |
| 서버 2 | 8081 | 서버 1 |
| 서버 3 | 8082 | 서버 2 |
| 서버 4 | 8083 | 서버 3 |

서버 간 수집 동기화는 Redis에 저장된 거래소별 시작 및 완료 시간을 활용합니다.

각 서버는 참조 서버의 수집 시간을 확인하고 다음 수집 시작 시점을 계산하여 작업을 분산합니다.

※ 서버 4는 코드에 식별 및 참조 로직이 포함되어 있으며, 서버 4 배포 시 서버 1의 참조 대상을 서버 4로 변경하도록 주석에 명시되어 있습니다.

## 5. 데이터 처리 구조

### Redis

- 거래소별 캔들 데이터 저장
- 사용자 알림 구독 정보 저장
- 서버별 수집 시작 시간 저장
- 서버별 수집 완료 시간 저장
- 서버 간 수집 동기화 정보 공유

### Firebase Firestore

- 사용자 정보 조회
- 사용자 FCM 토큰 조회
- 푸시 알림 전송에 필요한 사용자 정보 관리

## 6. 알림 처리

Redis에 저장된 사용자 알림 구독 정보를 조회하고, 캔들 데이터와 목표 가격을 비교하여 조건 충족 시 푸시 알림을 전송합니다.

주요 처리 기능은 다음과 같습니다.

- Redis SCAN을 이용한 알림 구독 정보 조회
- 스레드 풀을 이용한 병렬 알림 검사
- 캔들 고가와 저가를 이용한 목표 가격 도달 여부 확인
- 중복 알림 방지
- 마지막 확인 시점 저장
- 구독 만료 3일 전 및 1일 전 알림
- FCM을 이용한 Android 및 iOS 푸시 알림 전송
- 유효하지 않은 FCM 토큰 예외 처리

알림 검사는 기본적으로 1분 간격으로 실행되며, 기본 병렬 처리 워커 수는 10개입니다.

## 7. 주요 API

| HTTP 메서드 | 경로 | 기능 |
|---|---|---|
| GET | /health | 서버 상태 확인 |
| GET | /api/v1/exchanges | 거래소 목록 조회 |
| GET | /api/v1/exchanges/{exchange_id} | 특정 거래소 데이터 조회 |
| GET | /api/v1/exchanges/all | 전체 거래소 데이터 조회 |
| GET | /api/v1/exchanges/data | 앱용 압축 데이터 조회 |
| POST | /api/v1/exchanges/{exchange_id}/update | 거래소 데이터 수동 갱신 |
| POST | /api/v1/notifications/subscribe | 알림 구독 등록 |
| GET | /api/v1/notifications/subscriptions/{userId} | 사용자 알림 구독 조회 |
| DELETE | /api/v1/notifications/unsubscribe | 알림 구독 해제 |
| GET | /api/v1/status/collection | 데이터 수집 상태 조회 |
| GET | /api/v1/status/redis | Redis 상태 및 데이터 현황 조회 |
| GET | /api/v1/status/candles/{exchange_id} | 거래소 캔들 시간 정보 조회 |

## 8. 주요 환경변수

| 환경변수 | 용도 |
|---|---|
| SERVER_HOST | 서버 호스트 |
| SERVER_PORT | 서버 포트 및 서버 그룹 구분 |
| REDIS_HOST | Redis 서버 주소 |
| REDIS_PORT | Redis 포트 |
| REDIS_DB | Redis 데이터베이스 번호 |
| REDIS_PASSWORD | Redis 인증 비밀번호 |
| REDIS_TTL_CANDLES | 캔들 데이터 보관 시간 |
| REDIS_TTL_NOTIFICATIONS | 알림 구독 정보 보관 시간 |
| FIREBASE_KEY_PATH | Firebase 인증 키 파일 경로 |
| FIREBASE_KEY_JSON | Firebase 인증 JSON |
| FIREBASE_SECRET_NAME | Firebase Secret Manager 설정 |
| EXCHANGES | 서버별 담당 거래소 목록 |
| API_TIMEOUT | 거래소 API 요청 제한 시간 |
| REQUEST_DELAY | API 요청 간 대기 시간 |
| NOTIFICATION_CHECKER_WORKERS | 알림 병렬 처리 워커 수 |
| LOG_LEVEL | 서버 로그 출력 수준 |

## 9. 데이터 수집 및 운영 방식

- 거래소별 데이터를 비동기 방식으로 수집
- 여러 거래소의 수집 작업을 동시에 실행
- 수집 완료 후 다음 사이클까지 5초 대기
- Redis를 활용하여 서버 간 수집 시점 동기화
- 수집 결과 및 오류 상태 기록
- 거래소별 최신 캔들 시간 정보 관리
- 한국 시간 오전 6시에 exchanges 컬렉션 캐시 자동 갱신
- 백그라운드에서 데이터 수집 및 알림 검사 실행

## 10. 참고 사항

서버 간 데이터 공유 및 수집 동기화에는 Redis가 사용됩니다.

시세 데이터 수집은 비동기 방식으로 처리하며, 알림 검사는 별도의 병렬 처리 구조로 실행됩니다.

Firebase Cloud Messaging을 통해 사용자 기기로 푸시 알림을 전달합니다.
