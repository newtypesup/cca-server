FROM python:3.11-slim

# 기본 패키지 설치
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential curl ca-certificates && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

# 의존성 설치
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

# 앱 소스 복사
COPY fastapi_server4.py .
COPY exchange_utils.py .

# Firebase 키 파일 복사 (GCP 환경에서는 환경변수로 주입)
# COPY 키.json .

# 포트 노출 (4그룹)
EXPOSE 8083

# 환경변수 설정
ENV SERVER_PORT=8083
ENV REDIS_HOST=redis
ENV REDIS_PORT=6379
ENV REDIS_DB=0

# 헬스체크
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:8083/health || exit 1

# 실행
CMD ["python", "fastapi_server4.py"]

