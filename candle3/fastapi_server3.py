import firebase_admin
from firebase_admin import credentials, firestore
import json
import time
import asyncio
import aiohttp
import os
import redis
import gzip
import base64
from typing import Dict, List, Optional
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import Response, JSONResponse
from pydantic import BaseModel
from datetime import datetime

# 거래소 유틸리티 모듈 import
from exchange_utils import ExchangeAPIClient, CandleDataBuilder, ExchangeResponseHandler, ExchangeDataValidator
from notification_checker import NotificationChecker

# 설정 상수
class Config:
    # Firebase 설정 (GCP 환경에서는 환경변수로 JSON 문자열 전달)
    FIREBASE_KEY_PATH = os.getenv('FIREBASE_KEY_PATH', None)
    FIREBASE_KEY_JSON = os.getenv('FIREBASE_KEY_JSON', None)  # GCP용 JSON 문자열
    FIREBASE_SECRET_NAME = os.getenv('FIREBASE_SECRET_NAME', None)  # Secret Manager용
    
    # 공통 거래소 목록 (여러 서버에서 중복 수집하는 거래소 - 동일한 키 사용)
    COMMON_EXCHANGES = ['gate', 'kraken', 'bitmart', 'digifinex', 'mxc', 'upbit', 'lbank', 'poloniex', 'binance', 'bybit_spot']
    
    # Redis 설정
    REDIS_HOST = os.getenv('REDIS_HOST', 'localhost')
    REDIS_PORT = int(os.getenv('REDIS_PORT', '6379'))
    REDIS_DB = int(os.getenv('REDIS_DB', '0'))
    REDIS_PASSWORD = os.getenv('REDIS_PASSWORD', None)
    # 캔들 데이터 TTL (기본값 3시간 = 10800초)
    REDIS_TTL_CANDLES = int(os.getenv('REDIS_TTL_CANDLES', '10800'))
    # 알림 구독 정보 TTL (기본값 30일 = 2592000초, 0이면 영구 저장)
    REDIS_TTL_NOTIFICATIONS = int(os.getenv('REDIS_TTL_NOTIFICATIONS', '2592000'))
    # 하위 호환성을 위한 기본 TTL (캔들 데이터용)
    REDIS_TTL = REDIS_TTL_CANDLES
    
    # 웹 서버 설정 (3그룹)
    SERVER_HOST = os.getenv('SERVER_HOST', '0.0.0.0')
    SERVER_PORT = int(os.getenv('SERVER_PORT', '8082'))
    
    # API 설정
    API_TIMEOUT = int(os.getenv('API_TIMEOUT', '10'))  # 타임아웃을 10초로 증가
    REQUEST_DELAY = float(os.getenv('REQUEST_DELAY', '1.0'))  # 요청 간격을 1초로 증가
    
    # 3그룹 거래소별 동시 요청 수
    DEFAULT_CONCURRENT = 9
    MAX_CONCURRENT = {
        'gate': 9, 'kraken': 9, 'bitmart': 9, 'digifinex': 4,
        'mxc': 19, 'upbit': 4, 'lbank': 9, 'poloniex': 6,
        'binance': 19, 'bybit_spot': 9, 'bithumb': 19, 'bingx': 19, 'bitget': 19
    }
    
    # 3그룹 거래소 목록
    EXCHANGES = os.getenv('EXCHANGES', 'gate,kraken,bitmart,digifinex,mxc,upbit,lbank,poloniex,binance,bybit_spot,bithumb,bingx,bitget').split(',')
    
    # 3그룹 API URL 설정
    API_URLS = {
        'gate': 'https://api.gateio.ws/api/v4/spot/candlesticks',
        'kraken': 'https://api.kraken.com/0/public/OHLC',
        'bitmart': 'https://api-cloud.bitmart.com/spot/quotation/v3/lite-klines',
        'digifinex': 'https://openapi.digifinex.com/v3/kline',
        'mxc': 'https://api.mexc.com/api/v3/klines',
        'upbit': 'https://api.upbit.com/v1/candles/minutes/1',
        'lbank': 'https://api.lbkex.com/v2/kline.do',
        'poloniex': 'https://api.poloniex.com/markets',
        'binance': 'https://api.binance.com/api/v3/klines',
        'bybit': 'https://api.bybit.com/v5/market/kline',
        'bithumb': 'https://api.bithumb.com/public/candlestick',
        'bingx': 'https://open-api.bingx.com/openApi/spot/v1/market/kline',
        'bitget': 'https://api.bitget.com/api/v2/spot/market/candles'
    }

# FastAPI 앱 생성
app = FastAPI(
    title="CCA Price API Server 3",
    description="3그룹 거래소 가격 데이터 API",
    version="1.0.0"
)

# Firebase 초기화
def initialize_firebase():
    """Firebase 초기화 (GCP 환경 대응)"""
    try:
        if Config.FIREBASE_SECRET_NAME:
            # GCP Secret Manager 사용 (가장 안전)
            from google.cloud import secretmanager
            client = secretmanager.SecretManagerServiceClient()
            name = f"projects/{os.getenv('GOOGLE_CLOUD_PROJECT')}/secrets/{Config.FIREBASE_SECRET_NAME}/versions/latest"
            response = client.access_secret_version(request={"name": name})
            key_data = json.loads(response.payload.data.decode("UTF-8"))
            cred = credentials.Certificate(key_data)
        elif Config.FIREBASE_KEY_JSON:
            # GCP 환경: JSON 문자열을 직접 사용
            import json
            key_data = json.loads(Config.FIREBASE_KEY_JSON)
            cred = credentials.Certificate(key_data)
        else:
            # 로컬 환경: 파일 경로 사용
            cred = credentials.Certificate(Config.FIREBASE_KEY_PATH)
        
        firebase_admin.initialize_app(cred)
        return firestore.client()
    except Exception as e:
        print(f"❌ Firebase 초기화 실패: {e}")
        return None

# Firebase 초기화
db = initialize_firebase()

# Redis 초기화
redis_client = None

def initialize_redis():
    """Redis 연결 초기화"""
    global redis_client
    try:
        redis_client = redis.Redis(
            host=Config.REDIS_HOST,
            port=Config.REDIS_PORT,
            db=Config.REDIS_DB,
            password=Config.REDIS_PASSWORD,
            decode_responses=True
        )
        # 연결 테스트
        redis_client.ping()
        print(f"✅ Redis 연결 성공: {Config.REDIS_HOST}:{Config.REDIS_PORT}")
        return redis_client
    except Exception as e:
        print(f"❌ Redis 연결 실패: {e}")
        return None

# 전역 변수로 데이터 수집 상태 관리
data_collection_status = {
    "is_running": False,
    "last_cycle": None,
    "cycle_count": 0,
    "last_update": None,
    "exchanges_status": {}
}

# exchanges_version 캐싱을 위한 전역 변수 (한국 시간 오전 6시 기준 일일 갱신)
exchanges_version_cache = {
    "version": None,
    "last_updated": None,
    "refresh_hour": 6,  # 한국 시간 오전 6시에 갱신
    "cache_date": None  # 캐시된 날짜 (YYYYMMDD)
}

# exchanges 컬렉션 데이터 캐싱 (exchanges_version -1일 기준)
# 서버에서 사용할 경량 버전 (심볼 추출용)
exchanges_data_cache = {
    "version": None,  # 사용된 exchanges_version - 1일
    "data": {},  # {exchange_id: {tickers: {...}, ...}}
    "last_updated": None,
    "cache_date": None
}

# 앱으로 전송할 압축 버전 (전체 필드 포함)
exchanges_data_cache_compressed = {
    "version": None,  # 사용된 exchanges_version - 1일
    "compressed_data": None,  # gzip으로 압축된 base64 인코딩된 데이터
    "data_size": 0,  # 원본 데이터 크기 (bytes)
    "compressed_size": 0,  # 압축 후 크기 (bytes)
    "last_updated": None,
    "cache_date": None
}

# Pydantic 모델들
class HealthResponse(BaseModel):
    status: str
    timestamp: str
    redis_connected: bool

class ExchangeDataResponse(BaseModel):
    success: bool
    data: Optional[List[Dict]] = None
    exchange_id: Optional[str] = None
    base: Optional[str] = None
    target: Optional[str] = None
    count: Optional[int] = None
    error: Optional[str] = None

class CandleTimeInfo(BaseModel):
    symbol: str
    last_closed_time: Optional[str] = None
    current_candle_time: Optional[str] = None
    time_diff_minutes: Optional[int] = None

class ExchangeStatus(BaseModel):
    exchange_id: str
    last_run: Optional[str] = None
    symbols_count: int
    success: bool
    error_message: Optional[str] = None
    latest_candle_times: Optional[List[CandleTimeInfo]] = None

class DataCollectionStatus(BaseModel):
    is_running: bool
    last_cycle: Optional[str] = None
    cycle_count: int
    last_update: Optional[str] = None
    exchanges_status: Dict[str, ExchangeStatus] = {}

class NotificationSubscriptionRequest(BaseModel):
    userId: str
    exchangeId: str
    base: str
    target: str
    thresholdPrice: float

# API 엔드포인트들
@app.get("/health", response_model=HealthResponse)
async def health_check():
    """헬스 체크 엔드포인트"""
    try:
        return HealthResponse(
            status="healthy",
            timestamp=time.strftime('%Y-%m-%d %H:%M:%S'),
            redis_connected=redis_client is not None
        )
    except Exception as e:
        print(f"❌ Health check error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/v3/exchanges")
async def get_exchange_list():
    """지원되는 거래소 목록 조회 API"""
    return {
        "success": True,
        "exchanges": Config.EXCHANGES,
        "count": len(Config.EXCHANGES)
    }

@app.get("/api/v3/exchanges/{exchange_id}")
async def get_exchange_data(
    exchange_id: str,
    base: Optional[str] = Query(None),
    target: Optional[str] = Query(None)
):
    """거래소 데이터 조회 API"""
    try:
        if base and target:
            # 특정 심볼 조회
            data = get_from_redis(exchange_id, base, target)
            if data:
                return ExchangeDataResponse(
                    success=True,
                    data=[data],
                    exchange_id=exchange_id,
                    base=base,
                    target=target
                )
            else:
                raise HTTPException(
                    status_code=404, 
                    detail=f"데이터를 찾을 수 없습니다: {exchange_id}:{base}:{target}"
                )
        else:
            # 거래소의 모든 심볼 조회
            data = get_from_redis(exchange_id)
            if data:
                return ExchangeDataResponse(
                    success=True,
                    data=data,
                    exchange_id=exchange_id,
                    count=len(data)
                )
            else:
                raise HTTPException(
                    status_code=404, 
                    detail=f"데이터를 찾을 수 없습니다: {exchange_id}"
                )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/v3/exchanges/all")
async def get_all_exchanges():
    """모든 거래소 데이터 조회 API"""
    try:
        all_data = {}
        for exchange_id in Config.EXCHANGES:
            data = get_from_redis(exchange_id)
            if data:
                all_data[exchange_id] = {
                    "count": len(data),
                    "data": data
                }
        
        return {
            "success": True,
            "exchanges": all_data,
            "total_exchanges": len(all_data)
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/v3/exchanges/data")
async def get_exchanges_data():
    """앱으로 전송할 exchanges 컬렉션 압축 데이터 조회 API (HTTP 캐싱 최적화)"""
    global exchanges_data_cache_compressed
    from fastapi.responses import JSONResponse
    
    try:
        # 압축 데이터 확인
        if (exchanges_data_cache_compressed["compressed_data"] is None or
            exchanges_data_cache_compressed["version"] is None):
            raise HTTPException(
                status_code=404,
                detail="exchanges 컬렉션 데이터가 아직 로드되지 않았습니다."
            )
        
        # ETag 생성 (version + cache_date로 고유성 보장)
        etag = f'"{exchanges_data_cache_compressed["version"]}-{exchanges_data_cache_compressed["cache_date"]}"'
        
        # 압축 데이터 반환 (HTTP 캐싱 헤더 포함)
        response_data = {
            "success": True,
            "version": exchanges_data_cache_compressed["version"],
            "cache_date": exchanges_data_cache_compressed["cache_date"],
            "data_size": exchanges_data_cache_compressed["data_size"],
            "compressed_size": exchanges_data_cache_compressed["compressed_size"],
            "compression_ratio": round(
                (1 - exchanges_data_cache_compressed["compressed_size"] / exchanges_data_cache_compressed["data_size"]) * 100,
                2
            ) if exchanges_data_cache_compressed["data_size"] > 0 else 0,
            "data": exchanges_data_cache_compressed["compressed_data"],  # base64 인코딩된 gzip 압축 데이터
            "encoding": "base64",  # 디코딩 방법 안내
            "compression": "gzip",  # 압축 방법 안내
            "last_updated": time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(exchanges_data_cache_compressed["last_updated"]))
        }
        
        # HTTP 캐싱 헤더 추가 (24시간 캐시, ETag 사용)
        headers = {
            "ETag": etag,
            "Cache-Control": "public, max-age=86400",  # 24시간 캐시
            "Content-Type": "application/json",
        }
        
        return JSONResponse(content=response_data, headers=headers)
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/api/v3/exchanges/{exchange_id}/update")
async def trigger_exchange_update(exchange_id: str):
    """거래소 데이터 수동 업데이트 API"""
    if exchange_id not in Config.EXCHANGES:
        raise HTTPException(
            status_code=400, 
            detail=f"지원되지 않는 거래소: {exchange_id}"
        )
    
    try:
        # 백그라운드에서 거래소 실행
        asyncio.create_task(fetch_single_exchange_async(exchange_id))
        
        return {
            "success": True,
            "message": f"{exchange_id} 데이터 업데이트가 시작되었습니다.",
            "exchange_id": exchange_id
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/api/v3/notifications/subscribe")
async def subscribe_notification(request: NotificationSubscriptionRequest):
    """알림 구독 정보를 Redis에 저장"""
    global redis_client
    try:
        if redis_client is None:
            raise HTTPException(status_code=503, detail="Redis 연결되지 않음")
        
        # Redis 키 생성: notification:{userId}:{exchangeId}:{base}:{target}
        key = f"notification:{request.userId}:{request.exchangeId}:{request.base}:{request.target}"
        
        # 저장할 데이터 구성
        subscription_timestamp = time.time()
        data = {
            "userId": request.userId,
            "exchangeId": request.exchangeId,
            "base": request.base,
            "target": request.target,
            "thresholdPrice": request.thresholdPrice,
            "timestamp": subscription_timestamp,
            "lastCheckedTimestamp": subscription_timestamp,  # 마지막 체크 타임스탬프 (초기값은 구독 시점)
            "createdAt": time.strftime('%Y-%m-%d %H:%M:%S'),
            "isActive": True
        }
        
        # JSON 문자열로 변환
        json_data = json.dumps(data, ensure_ascii=False, cls=DecimalEncoder)
        
        # Redis에 저장
        redis_client.set(key, json_data)
        
        # TTL 설정 (0이면 영구 저장)
        if Config.REDIS_TTL_NOTIFICATIONS > 0:
            redis_client.expire(key, Config.REDIS_TTL_NOTIFICATIONS)
        
        print(f"✅ 알림 구독 정보 저장: {key} (가격: {request.thresholdPrice})")
        
        return {
            "success": True,
            "message": "알림 구독 정보가 저장되었습니다.",
            "key": key
        }
    except HTTPException:
        raise
    except Exception as e:
        print(f"❌ 알림 구독 정보 저장 실패: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/v3/notifications/subscriptions/{userId}")
async def get_user_subscriptions(userId: str):
    """사용자의 모든 알림 구독 정보 조회"""
    global redis_client
    try:
        if redis_client is None:
            raise HTTPException(status_code=503, detail="Redis 연결되지 않음")
        
        # 사용자의 모든 알림 구독 정보 조회
        pattern = f"notification:{userId}:*"
        keys = redis_client.keys(pattern)
        
        subscriptions = []
        for key in keys:
            data_str = redis_client.get(key)
            if data_str:
                try:
                    data = json.loads(data_str)
                    subscriptions.append(data)
                except json.JSONDecodeError:
                    continue
        
        return {
            "success": True,
            "userId": userId,
            "count": len(subscriptions),
            "subscriptions": subscriptions
        }
    except HTTPException:
        raise
    except Exception as e:
        print(f"❌ 알림 구독 정보 조회 실패: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/api/v3/notifications/extend")
async def extend_notification_ttl(
    userId: str = Query(...),
    exchangeId: str = Query(...),
    base: str = Query(...),
    target: str = Query(...)
):
    """알림 구독 정보 TTL 연장 (30일로 재설정)"""
    global redis_client
    try:
        if redis_client is None:
            raise HTTPException(status_code=503, detail="Redis 연결되지 않음")
        
        # Redis 키 생성
        key = f"notification:{userId}:{exchangeId}:{base}:{target}"
        
        # 기존 구독 정보 조회
        subscription_data_str = redis_client.get(key)
        if not subscription_data_str:
            raise HTTPException(status_code=404, detail="알림 구독 정보를 찾을 수 없습니다")
        
        subscription_data = json.loads(subscription_data_str)
        
        # 비활성화된 구독은 연장 불가
        if not subscription_data.get("isActive", True):
            raise HTTPException(status_code=400, detail="비활성화된 알림 구독은 연장할 수 없습니다")
        
        # TTL 연장 (30일 = 2592000초)
        redis_client.expire(key, Config.REDIS_TTL_NOTIFICATIONS)
        
        # TTL 경고 전송 기록 초기화 (다시 알림을 받을 수 있도록)
        if "ttlWarningSent" in subscription_data:
            subscription_data["ttlWarningSent"] = {}
            updated_data_str = json.dumps(subscription_data, ensure_ascii=False, cls=DecimalEncoder)
            redis_client.set(key, updated_data_str)
            # TTL도 다시 설정
            redis_client.expire(key, Config.REDIS_TTL_NOTIFICATIONS)
        
        print(f"✅ 알림 구독 정보 TTL 연장: {key} (30일로 재설정)")
        
        return {
            "success": True,
            "message": "알림 구독 정보가 30일 연장되었습니다.",
            "key": key,
            "ttl_seconds": Config.REDIS_TTL_NOTIFICATIONS
        }
    except HTTPException:
        raise
    except Exception as e:
        print(f"❌ 알림 구독 정보 TTL 연장 실패: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.delete("/api/v3/notifications/unsubscribe")
async def unsubscribe_notification(
    userId: str = Query(...),
    exchangeId: str = Query(...),
    base: str = Query(...),
    target: str = Query(...)
):
    """알림 구독 정보 삭제"""
    global redis_client
    try:
        if redis_client is None:
            raise HTTPException(status_code=503, detail="Redis 연결되지 않음")
        
        # Redis 키 생성
        key = f"notification:{userId}:{exchangeId}:{base}:{target}"
        
        # 삭제
        deleted = redis_client.delete(key)
        
        if deleted > 0:
            print(f"✅ 알림 구독 정보 삭제: {key}")
            return {
                "success": True,
                "message": "알림 구독 정보가 삭제되었습니다.",
                "key": key
            }
        else:
            return {
                "success": False,
                "message": "알림 구독 정보를 찾을 수 없습니다.",
                "key": key
            }
    except HTTPException:
        raise
    except Exception as e:
        print(f"❌ 알림 구독 정보 삭제 실패: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/v3/status/collection", response_model=DataCollectionStatus)
async def get_data_collection_status():
    """데이터 수집 상태 조회 API"""
    try:
        return DataCollectionStatus(**data_collection_status)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/v3/status/redis")
async def get_redis_status():
    """Redis 상태 및 데이터 현황 조회 API (메모리 상세 분석 포함)"""
    try:
        if redis_client is None:
            raise HTTPException(status_code=503, detail="Redis 연결되지 않음")
        
        # Redis 메모리 정보 상세 조회
        info = redis_client.info('memory')
        used_memory = info.get('used_memory', 0)
        used_memory_mb = round(used_memory / 1024 / 1024, 2)
        used_memory_human = info.get('used_memory_human', 'N/A')
        maxmemory = info.get('maxmemory', 0)
        maxmemory_mb = round(maxmemory / 1024 / 1024, 2) if maxmemory > 0 else 0
        maxmemory_human = info.get('maxmemory_human', 'N/A')
        memory_usage_percent = round((used_memory / maxmemory * 100), 2) if maxmemory > 0 else 0
        
        # 각 거래소별 데이터 개수 및 크기 조회
        exchanges_data = {}
        total_keys = 0
        total_size_bytes = 0
        
        for exchange_id in Config.EXCHANGES:
            # 모든 거래소는 거래소명만 사용
            pattern = f"{exchange_id}:*"
            keys = redis_client.keys(pattern)
            key_count = len(keys) if keys else 0
            total_keys += key_count
            
            # 각 거래소의 실제 데이터 크기 계산
            exchange_size = 0
            if keys:
                for key in keys[:10]:  # 샘플 10개만 확인 (성능 고려)
                    try:
                        size = redis_client.memory_usage(key)
                        if size:
                            exchange_size += size
                    except:
                        pass
                # 샘플 평균으로 전체 추정
                if exchange_size > 0:
                    avg_size = exchange_size / min(10, len(keys))
                    exchange_size = avg_size * key_count
            
            exchanges_data[exchange_id] = {
                "keys_count": key_count,
                "estimated_size_kb": round(exchange_size / 1024, 2),
                "pattern": pattern
            }
            total_size_bytes += exchange_size
        
        # 전체 키 개수 확인 (모든 거래소 통합)
        all_exchange_keys = {}
        for exchange_id in ['gate', 'bitmart', 'kraken', 'mxc', 'digifinex', 'upbit', 'poloniex', 'lbank',
                           'binance', 'bybit_spot', 'bithumb', 'bingx', 'bitget']:
            pattern = f"{exchange_id}:*"
            keys = redis_client.keys(pattern)
            key_count = len(keys) if keys else 0
            if key_count > 0:
                all_exchange_keys[exchange_id] = key_count
        
        return {
            "success": True,
            "redis_connected": True,
            "memory": {
                "used_memory_mb": used_memory_mb,
                "used_memory_human": used_memory_human,
                "maxmemory_mb": maxmemory_mb,
                "maxmemory_human": maxmemory_human,
                "memory_usage_percent": memory_usage_percent,
                "available_memory_mb": round((maxmemory - used_memory) / 1024 / 1024, 2) if maxmemory > 0 else None
            },
            "keys": {
                "total_keys": total_keys,
                "all_exchanges_total": sum(all_exchange_keys.values()),
                "exchanges_breakdown": all_exchange_keys,
                "estimated_total_symbols": 18100  # 실제 총 심볼 수 (참고용)
            },
            "estimated_data_size_kb": round(total_size_bytes / 1024, 2),
            "exchanges": exchanges_data,
            "memory_analysis": {
                "estimated_symbols_per_exchange": round(sum(all_exchange_keys.values()) / len(all_exchange_keys), 2) if all_exchange_keys else 0,
                "estimated_memory_per_symbol_bytes": round(total_size_bytes / sum(all_exchange_keys.values()), 2) if sum(all_exchange_keys.values()) > 0 else 0,
                "estimated_total_memory_mb": round((total_size_bytes * 2) / 1024 / 1024, 2)  # Redis 오버헤드 포함 (2배 추정)
            },
            "note": "캔들 데이터는 API에서 10개를 받아오지만, Redis에는 last_closed와 current_candle 2개만 저장됩니다. 총 심볼 수는 약 18,100개입니다.",
            "timestamp": time.strftime('%Y-%m-%d %H:%M:%S')
        }
        
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/v3/status/candles/{exchange_id}")
async def get_exchange_candle_times(exchange_id: str):
    """특정 거래소의 캔들 시간 정보 조회 API"""
    try:
        if exchange_id not in Config.EXCHANGES:
            raise HTTPException(
                status_code=400, 
                detail=f"지원되지 않는 거래소: {exchange_id}"
            )
        
        # Redis에서 거래소 데이터 조회
        data = get_from_redis(exchange_id)
        
        if not data:
            raise HTTPException(
                status_code=404, 
                detail=f"{exchange_id} 데이터를 찾을 수 없습니다."
            )
        
        # 캔들 시간 정보 추출
        candle_times = extract_candle_time_info(exchange_id, data)
        
        return {
            "success": True,
            "exchange_id": exchange_id,
            "total_symbols": len(data),
            "sample_candle_times": candle_times,
            "timestamp": time.strftime('%Y-%m-%d %H:%M:%S')
        }
        
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

def extract_candle_time_info(exchange_id: str, data: List[Dict]) -> List[CandleTimeInfo]:
    """캔들 데이터에서 시간 정보 추출"""
    candle_times = []
    
    if not data:
        return candle_times
    
    # 최대 5개 심볼만 샘플로 확인 (성능 고려)
    sample_data = data[:5]
    
    for item in sample_data:
        symbol = f"{item.get('base', '')}-{item.get('target', '')}"
        
        # 거래소별로 다른 시간 필드 처리
        last_closed_time = None
        current_candle_time = None
        time_diff_minutes = None
        
        try:
            # 실제 캔들 데이터 구조 확인을 위해 디버그 출력
            print(f"🔍 {exchange_id} {symbol} 데이터 구조 확인:")
            print(f"  - last_closed keys: {list(item.get('last_closed', {}).keys())}")
            print(f"  - current_candle keys: {list(item.get('current_candle', {}).keys())}")
            
            last_closed = item.get('last_closed', {})
            current_candle = item.get('current_candle', {})
            
            # 모든 가능한 시간 필드 확인
            time_fields = ['timestamp', 'ts', 'time', 'datetime', 'openTime', 'closeTime']
            
            for time_field in time_fields:
                if time_field in last_closed:
                    timestamp = last_closed[time_field]
                    if isinstance(timestamp, (int, float)) and timestamp > 0:
                        # 밀리초인지 초인지 판단
                        if timestamp > 1e10:  # 밀리초
                            last_closed_time = datetime.fromtimestamp(timestamp / 1000).strftime('%Y-%m-%d %H:%M:%S')
                        else:  # 초
                            last_closed_time = datetime.fromtimestamp(timestamp).strftime('%Y-%m-%d %H:%M:%S')
                        print(f"  ✅ {time_field}: {last_closed_time}")
                        break
                
                if time_field in current_candle:
                    timestamp = current_candle[time_field]
                    if isinstance(timestamp, (int, float)) and timestamp > 0:
                        # 밀리초인지 초인지 판단
                        if timestamp > 1e10:  # 밀리초
                            current_candle_time = datetime.fromtimestamp(timestamp / 1000).strftime('%Y-%m-%d %H:%M:%S')
                        else:  # 초
                            current_candle_time = datetime.fromtimestamp(timestamp).strftime('%Y-%m-%d %H:%M:%S')
                        print(f"  ✅ {time_field}: {current_candle_time}")
                        break
            
            # 시간 차이 계산 (현재 시간과의 차이)
            if last_closed_time:
                try:
                    last_time = datetime.strptime(last_closed_time, '%Y-%m-%d %H:%M:%S')
                    current_time = datetime.now()
                    time_diff_minutes = int((current_time - last_time).total_seconds() / 60)
                except:
                    pass
                    
        except Exception as e:
            print(f"⚠️ {exchange_id} {symbol} 시간 정보 추출 실패: {e}")
        
        candle_times.append(CandleTimeInfo(
            symbol=symbol,
            last_closed_time=last_closed_time,
            current_candle_time=current_candle_time,
            time_diff_minutes=time_diff_minutes
        ))
    
    return candle_times

# ============================================================================
# [임시 테스트 코드] GCS 버킷 테스트 엔드포인트
# 정상 확인 후 이 블록 전체를 삭제하세요 (시작 ~ Redis 관련 함수들 주석 전까지)
# ============================================================================
@app.post("/api/v3/test/export-to-gcs")
async def export_redis_to_gcs(
    bucket_name: str = Query(..., description="GCS 버킷 이름"),
    server_group: str = Query("3", description="서버 그룹 번호")
):
    """
    Redis의 모든 캔들 데이터를 GCS 버킷에 저장 (테스트용)
    - 타임스탬프 연속성 검증
    - 모든 심볼 수집 현황 확인
    """
    try:
        from google.cloud import storage
        from datetime import datetime, timezone
        
        if redis_client is None:
            raise HTTPException(status_code=503, detail="Redis 연결되지 않음")
        
        # GCS 클라이언트 초기화
        storage_client = storage.Client()
        bucket = storage_client.bucket(bucket_name)
        
        # Redis에서 모든 캔들 데이터 수집
        all_candles_data = {}
        timestamp_analysis = {}
        symbol_counts = {}
        missing_symbols = []
        timestamp_gaps = []
        
        print(f"🔄 Redis에서 캔들 데이터 수집 시작...")
        
        for exchange_id in Config.EXCHANGES:
            pattern = f"{exchange_id}:*"
            keys = redis_client.keys(pattern)
            
            if not keys:
                missing_symbols.append(exchange_id)
                continue
            
            exchange_data = []
            exchange_timestamps = []
            symbol_count = 0
            
            for key in keys:
                key_str = key.decode('utf-8') if isinstance(key, bytes) else key
                parts = key_str.split(':')
                if len(parts) >= 3:
                    base = parts[1]
                    target = parts[2]
                    symbol = f"{base}_{target}"
                else:
                    symbol = key_str
                
                data_str = redis_client.get(key)
                if data_str:
                    try:
                        data = json.loads(data_str)
                        exchange_data.append({
                            'key': key_str,
                            'symbol': symbol,
                            'data': data
                        })
                        symbol_count += 1
                        
                        # 타임스탬프 추출 및 분석
                        last_closed = data.get('last_closed', {})
                        current_candle = data.get('current_candle', {})
                        
                        # 타임스탬프 필드 찾기
                        for candle in [last_closed, current_candle]:
                            for time_field in ['timestamp', 'ts', 'time', 'openTime', 'closeTime']:
                                if time_field in candle:
                                    ts = candle[time_field]
                                    if isinstance(ts, (int, float)) and ts > 0:
                                        # 밀리초를 초로 변환
                                        if ts > 1e10:
                                            ts = ts / 1000
                                        exchange_timestamps.append({
                                            'symbol': symbol,
                                            'timestamp': ts,
                                            'field': time_field
                                        })
                                        break
                    except Exception as e:
                        print(f"⚠️ {key_str} 파싱 실패: {e}")
            
            all_candles_data[exchange_id] = exchange_data
            symbol_counts[exchange_id] = symbol_count
            
            # 타임스탬프 연속성 검증
            if exchange_timestamps:
                exchange_timestamps.sort(key=lambda x: x['timestamp'])
                timestamp_analysis[exchange_id] = {
                    'total_symbols': symbol_count,
                    'timestamps_count': len(exchange_timestamps),
                    'oldest_timestamp': exchange_timestamps[0]['timestamp'],
                    'newest_timestamp': exchange_timestamps[-1]['timestamp'],
                    'oldest_datetime': datetime.fromtimestamp(exchange_timestamps[0]['timestamp']).isoformat(),
                    'newest_datetime': datetime.fromtimestamp(exchange_timestamps[-1]['timestamp']).isoformat()
                }
                
                # 타임스탬프 간격 확인 (1분 캔들이므로 60초 간격이어야 함)
                for i in range(1, len(exchange_timestamps)):
                    gap = exchange_timestamps[i]['timestamp'] - exchange_timestamps[i-1]['timestamp']
                    if gap > 120:  # 2분 이상 간격이면 문제
                        timestamp_gaps.append({
                            'exchange_id': exchange_id,
                            'symbol': exchange_timestamps[i]['symbol'],
                            'gap_seconds': gap,
                            'gap_minutes': round(gap / 60, 2)
                        })
        
        # 공통 거래소 분류
        common_exchanges_found = []
        unique_exchanges_found = []
        for exchange_id in Config.EXCHANGES:
            if exchange_id in Config.COMMON_EXCHANGES:
                common_exchanges_found.append(exchange_id)
            else:
                unique_exchanges_found.append(exchange_id)
        
        # 결과 요약 생성
        summary = {
            'server_group': server_group,
            'export_time': datetime.now(timezone.utc).isoformat(),
            'exchanges': list(Config.EXCHANGES),
            'total_exchanges': len(Config.EXCHANGES),
            'common_exchanges': {
                'list': common_exchanges_found,
                'count': len(common_exchanges_found),
                'note': '공통 거래소는 여러 서버에서 중복 수집됩니다'
            },
            'unique_exchanges': {
                'list': unique_exchanges_found,
                'count': len(unique_exchanges_found),
                'note': '이 서버에서만 수집하는 거래소'
            },
            'symbol_counts': symbol_counts,
            'total_symbols': sum(symbol_counts.values()),
            'missing_exchanges': missing_symbols,
            'timestamp_analysis': timestamp_analysis,
            'timestamp_gaps': timestamp_gaps,
            'has_timestamp_gaps': len(timestamp_gaps) > 0,
            'note': '공통 거래소는 여러 서버에서 중복 수집되므로, 전체 확인 시 각 서버별로 동일한 거래소가 나타날 수 있습니다'
        }
        
        # JSON 파일로 저장
        timestamp_str = datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')
        filename = f"server{server_group}_candles_test_{timestamp_str}.json"
        
        export_data = {
            'summary': summary,
            'candles_data': all_candles_data
        }
        
        # GCS에 업로드
        blob = bucket.blob(f"test/{filename}")
        blob.upload_from_string(
            json.dumps(export_data, indent=2, ensure_ascii=False),
            content_type='application/json'
        )
        
        print(f"✅ GCS 업로드 완료: gs://{bucket_name}/test/{filename}")
        
        return {
            'success': True,
            'bucket': bucket_name,
            'filename': filename,
            'gcs_path': f"gs://{bucket_name}/test/{filename}",
            'summary': summary
        }
        
    except ImportError:
        raise HTTPException(
            status_code=500, 
            detail="google-cloud-storage 라이브러리가 설치되지 않았습니다. pip install google-cloud-storage"
        )
    except Exception as e:
        print(f"❌ GCS 업로드 실패: {e}")
        raise HTTPException(status_code=500, detail=str(e))
# ============================================================================
# [임시 테스트 코드] 끝 - 위 블록 전체를 삭제하세요
# ============================================================================

# Redis 관련 함수들
def get_from_redis(exchange_id, base=None, target=None):
    """Redis에서 거래소 데이터 조회"""
    global redis_client
    try:
        if redis_client is None:
            print("❌ Redis 클라이언트가 연결되지 않았습니다.")
            return None
        
        if base and target:
            # 특정 심볼 조회 (모든 거래소는 거래소명만 사용)
            key = f"{exchange_id}:{base}:{target}"
            data = redis_client.get(key)
            if data:
                return json.loads(data)
            else:
                print(f"❌ Redis에서 데이터를 찾을 수 없습니다: {key}")
                return None
        else:
            # 거래소의 모든 심볼 조회 (모든 거래소는 거래소명만 사용)
            pattern = f"{exchange_id}:*"
            keys = redis_client.keys(pattern)
            if keys:
                all_data = []
                for key in keys:
                    data = redis_client.get(key)
                    if data:
                        all_data.append(json.loads(data))
                print(f"✅ {exchange_id}: {len(all_data)}개 조회")
                return all_data
            else:
                print(f"❌ {exchange_id} 데이터 없음")
                return None
            
    except Exception as e:
        print(f"❌ Redis 조회 실패: {e}")
        return None

# 과학적 표기법 방지를 위한 JSON 인코더
class DecimalEncoder(json.JSONEncoder):
    def encode(self, obj):
        if isinstance(obj, float):
            # 매우 작은 수는 0으로 처리
            if abs(obj) < 1e-10:
                return "0.0"
            # 과학적 표기법 방지 - 최대 12자리 소수점으로 충분히 정밀하게
            formatted = f"{obj:.12f}"
            # 불필요한 0 제거
            if '.' in formatted:
                formatted = formatted.rstrip('0').rstrip('.')
            # 빈 문자열이 되면 "0"으로 처리
            if not formatted:
                formatted = "0"
            return formatted
        elif isinstance(obj, list):
            return "[" + ",".join(self.encode(item) for item in obj) + "]"
        elif isinstance(obj, dict):
            return "{" + ",".join(f'"{k}":{self.encode(v)}' for k, v in obj.items()) + "}"
        return super().encode(obj)

def get_server_group_id():
    """서버 그룹 ID 계산 (SERVER_PORT 기반)"""
    # 8080 → 1, 8081 → 2, 8082 → 3
    port = Config.SERVER_PORT
    if port == 8080:
        return 1
    elif port == 8081:
        return 2
    elif port == 8082:
        return 3
    else:
        # 기본값 (포트가 다를 경우 포트 번호로 계산)
        return port - 8079

def get_reference_server_id(server_group_id):
    """참조할 서버 ID 계산"""
    # 서버1은 서버3 참고, 서버2는 서버1 참고, 서버3은 서버2 참고
    # 순환 구조: 1→3→2→1
    # TODO: 서버4 배포 시 서버1은 서버4를 참고하도록 변경 필요 (1→4→3→2→1)
    if server_group_id == 1:
        return 3  # 서버1은 서버3 참고
    elif server_group_id == 2:
        return 1  # 서버2는 서버1 참고
    elif server_group_id == 3:
        return 2  # 서버3은 서버2 참고
    elif server_group_id == 4:
        return 3  # 서버4는 서버3 참고 (서버4 배포 시)
    return None

def save_completion_time(exchange_id, server_group_id, completion_time_seconds):
    """Redis에 거래소별 수집 완료 시간 저장 (딜레이 +2초 보정)"""
    global redis_client
    try:
        if redis_client is None:
            return False
        
        # 딜레이에 +2초를 더했으므로, 실제 순수 수집 시간은 -2초
        pure_collection_time = completion_time_seconds - 2
        
        key = f"sync:{exchange_id}:server{server_group_id}:completion_time"
        redis_client.set(key, pure_collection_time, ex=3600)  # 1시간 TTL
        return True
    except Exception as e:
        print(f"⚠️ 완료 시간 저장 실패 ({exchange_id}, server{server_group_id}): {e}")
        return False

def get_reference_completion_time(exchange_id, reference_server_id):
    """참조할 서버의 완료 시간 조회"""
    global redis_client
    try:
        if redis_client is None:
            return None
        
        key = f"sync:{exchange_id}:server{reference_server_id}:completion_time"
        time_str = redis_client.get(key)
        if time_str:
            completion_time = float(time_str)
            # 수집 시간이 0이거나 너무 짧으면 None 반환 (고정 시간 사용)
            if completion_time > 5:  # 최소 5초 이상만 유효
                return completion_time
        return None
    except Exception as e:
        print(f"⚠️ 완료 시간 조회 실패 ({exchange_id}, server{reference_server_id}): {e}")
        return None

def save_start_time(exchange_id, server_group_id, start_timestamp):
    """Redis에 거래소별 수집 시작 시점 저장"""
    global redis_client
    try:
        if redis_client is None:
            return False
        
        key = f"sync:{exchange_id}:server{server_group_id}:start_time"
        redis_client.set(key, start_timestamp, ex=3600)  # 1시간 TTL
        return True
    except Exception as e:
        print(f"⚠️ 시작 시점 저장 실패 ({exchange_id}, server{server_group_id}): {e}")
        return False

def get_reference_start_time(exchange_id, reference_server_id):
    """참조할 서버의 시작 시점 조회"""
    global redis_client
    try:
        if redis_client is None:
            return None
        
        key = f"sync:{exchange_id}:server{reference_server_id}:start_time"
        time_str = redis_client.get(key)
        if time_str:
            start_time = float(time_str)
            return start_time
        return None
    except Exception as e:
        print(f"⚠️ 시작 시점 조회 실패 ({exchange_id}, server{reference_server_id}): {e}")
        return None

def get_my_completion_time(exchange_id, server_group_id):
    """자신이 측정한 완료 시간 조회"""
    global redis_client
    try:
        if redis_client is None:
            return None
        
        key = f"sync:{exchange_id}:server{server_group_id}:completion_time"
        time_str = redis_client.get(key)
        if time_str:
            completion_time = float(time_str)
            if completion_time > 5:  # 최소 5초 이상만 유효
                return completion_time
        return None
    except Exception as e:
        print(f"⚠️ 완료 시간 조회 실패 ({exchange_id}, server{server_group_id}): {e}")
        return None

def get_active_server_count():
    """활성 서버 개수 동적 감지 (Redis에서 확인)"""
    global redis_client
    try:
        if redis_client is None:
            return 3  # 기본값: 3개 서버
        
        # 서버4가 활성화되어 있는지 확인 (서버4의 완료 시간이 있는지 체크)
        # 공통 거래소 중 하나(gate)로 확인
        server4_key = f"sync:gate:server4:completion_time"
        server4_exists = redis_client.exists(server4_key)
        
        if server4_exists:
            return 4
        else:
            return 3
    except Exception as e:
        print(f"⚠️ 서버 개수 감지 실패: {e}, 기본값 3 사용")
        return 3

async def wait_for_previous_server_completion(exchange_id, previous_server_id, timeout=600):
    """이전 서버의 완료를 대기 (첫 사이클용)"""
    global redis_client
    try:
        if redis_client is None:
            return False
        
        # 이전 서버의 완료 시간이 저장될 때까지 대기
        key = f"sync:{exchange_id}:server{previous_server_id}:completion_time"
        start_time = time.time()
        
        while time.time() - start_time < timeout:
            if redis_client.exists(key):
                return True
            await asyncio.sleep(1)  # 1초마다 체크
        
        return False
    except Exception as e:
        print(f"⚠️ 이전 서버 완료 대기 실패 ({exchange_id}, server{previous_server_id}): {e}")
        return False

async def calculate_sync_delay(exchange_id, server_group_id):
    """공통 거래소 수집 딜레이 계산 및 대기 (시작 시점 기준)"""
    if exchange_id not in Config.COMMON_EXCHANGES:
        return 0  # 공통 거래소가 아니면 딜레이 없음
    
    # 자신의 완료 시간 조회 (첫 사이클 여부 확인)
    my_completion_time = get_my_completion_time(exchange_id, server_group_id)
    
    if my_completion_time is None:
        # 첫 사이클: 순차 실행
        if server_group_id == 1:
            # 서버1은 즉시 시작
            return 0
        elif server_group_id == 2:
            # 서버2는 서버1 완료 대기
            previous_server_id = 1
            print(f"⏳ {exchange_id.upper()} 첫 사이클: 서버1 완료 대기 중... (서버{server_group_id})")
            await wait_for_previous_server_completion(exchange_id, previous_server_id)
            return 0
        elif server_group_id == 3:
            # 서버3은 서버2 완료 대기
            previous_server_id = 2
            print(f"⏳ {exchange_id.upper()} 첫 사이클: 서버2 완료 대기 중... (서버{server_group_id})")
            await wait_for_previous_server_completion(exchange_id, previous_server_id)
            return 0
        elif server_group_id == 4:
            # 서버4는 서버3 완료 대기
            previous_server_id = 3
            print(f"⏳ {exchange_id.upper()} 첫 사이클: 서버3 완료 대기 중... (서버{server_group_id})")
            await wait_for_previous_server_completion(exchange_id, previous_server_id)
            return 0
        return 0
    else:
        # 이후 사이클: 참조 서버의 시작 시점 기준으로 계산
        reference_server_id = get_reference_server_id(server_group_id)
        if reference_server_id is None:
            return 0
        
        # 참조 서버의 시작 시점 조회
        reference_start_time = get_reference_start_time(exchange_id, reference_server_id)
        
        if reference_start_time is None:
            # 참조 서버의 시작 시점이 없으면 즉시 시작 (폴백)
            print(f"⚠️ {exchange_id.upper()} 참조 서버 시작 시점 없음, 즉시 시작 (서버{server_group_id})")
            return 0
        
        # 서버 개수 동적 감지
        server_count = get_active_server_count()
        
        # 딜레이 계산: (자신의 완료 시간 / 서버 개수) + 2초
        delay = (my_completion_time / server_count) + 2
        
        # 목표 시작 시점 계산
        target_start_time = reference_start_time + delay
        current_time = time.time()
        
        # 목표 시작 시점까지 대기
        wait_time = target_start_time - current_time
        
        if wait_time > 0:
            print(f"⏳ {exchange_id.upper()} 싱크 대기: {round(wait_time, 2)}초 (서버{server_group_id}, 참조: 서버{reference_server_id}, 서버수: {server_count})")
            await asyncio.sleep(wait_time)
            return wait_time
        else:
            # 이미 목표 시점이 지났으면 즉시 시작
            print(f"⚠️ {exchange_id.upper()} 목표 시작 시점 경과, 즉시 시작 (서버{server_group_id})")
            return 0

def merge_candles_by_timestamp(new_candles_dict, existing_data):
    """
    타임스탬프 기반으로 캔들 데이터 병합
    - 새 캔들 데이터와 기존 데이터의 타임스탬프를 비교
    - 겹치는 타임스탬프는 새 데이터로 업데이트
    - 지난 타임스탬프는 삭제
    - 항상 최신 10개만 유지
    
    Args:
        new_candles_dict: 새로 받은 캔들 데이터 (candle_1 ~ candle_10)
        existing_data: Redis에서 가져온 기존 데이터
        
    Returns:
        병합된 최종 캔들 데이터 (candle_1 ~ candle_10, 최신 10개만)
    """
    # 기존 캔들 데이터 추출
    existing_candles = []
    for i in range(1, 11):
        candle_key = f"candle_{i}"
        if candle_key in existing_data and existing_data[candle_key] is not None:
            existing_candles.append(existing_data[candle_key])
    
    # 새 캔들 데이터 추출
    new_candles = []
    for i in range(1, 11):
        candle_key = f"candle_{i}"
        if candle_key in new_candles_dict and new_candles_dict[candle_key] is not None:
            new_candles.append(new_candles_dict[candle_key])
    
    # 타임스탬프 기반으로 병합
    # 타임스탬프를 키로 하는 딕셔너리 생성 (중복 제거 및 최신 데이터 우선)
    candles_by_timestamp = {}
    
    # 기존 데이터 추가 (타임스탬프가 새 데이터와 겹치지 않는 것만)
    new_timestamps = {candle.get('timestamp') for candle in new_candles if candle.get('timestamp') is not None}
    for candle in existing_candles:
        timestamp = candle.get('timestamp')
        if timestamp is not None and timestamp not in new_timestamps:
            candles_by_timestamp[timestamp] = candle
    
    # 새 데이터 추가 (최신 데이터로 덮어쓰기)
    for candle in new_candles:
        timestamp = candle.get('timestamp')
        if timestamp is not None:
            candles_by_timestamp[timestamp] = candle
    
    # 타임스탬프 순서로 정렬 (오래된 순서)
    sorted_candles = sorted(candles_by_timestamp.values(), key=lambda x: x.get('timestamp', 0))
    
    # 최신 10개만 유지
    final_candles = sorted_candles[-10:] if len(sorted_candles) > 10 else sorted_candles
    
    # 결과 딕셔너리 구성
    result = {
        "exchange_id": new_candles_dict.get("exchange_id", existing_data.get("exchange_id")),
        "base": new_candles_dict.get("base", existing_data.get("base")),
        "target": new_candles_dict.get("target", existing_data.get("target"))
    }
    
    # candle_1 ~ candle_10으로 설정 (역순으로 처리하여 candle_1이 최신 데이터가 되도록 함)
    for i, candle in enumerate(reversed(final_candles), start=1):
        result[f"candle_{i}"] = candle
    
    # 10개 미만인 경우 None으로 채우기
    for i in range(len(final_candles) + 1, 11):
        result[f"candle_{i}"] = None
    
    return result

def save_to_redis(exchange_id, data):
    """Redis에 거래소 데이터 저장 (타임스탬프 기반 병합 + 파이프라인 최적화)"""
    global redis_client
    try:
        if redis_client is None:
            print("❌ Redis 클라이언트가 연결되지 않았습니다.")
            return False
        
        # 파이프라인을 사용한 배치 처리
        pipe = redis_client.pipeline()
        saved_count = 0
        total_size = 0
        
        for symbol_data in data:
            if 'base' in symbol_data and 'target' in symbol_data:
                base = symbol_data['base']
                target = symbol_data['target']
                # 키 형식: 모든 거래소는 거래소명만 사용 (예: bitget:BTC:USDT)
                key = f"{exchange_id}:{base}:{target}"
                
                # 기존 데이터 조회 (타임스탬프 병합을 위해)
                existing_data_json = None
                try:
                    existing_data_str = redis_client.get(key)
                    if existing_data_str:
                        existing_data_json = json.loads(existing_data_str)
                except Exception as e:
                    # 기존 데이터가 없거나 파싱 실패해도 계속 진행
                    existing_data_json = None
                
                # 기존 데이터가 있으면 타임스탬프 기반 병합
                if existing_data_json:
                    merged_data = merge_candles_by_timestamp(symbol_data, existing_data_json)
                else:
                    # 기존 데이터가 없으면 새 데이터 그대로 사용
                    merged_data = symbol_data
                
                # JSON 데이터를 문자열로 변환
                json_data = json.dumps(merged_data, ensure_ascii=False, indent=2, cls=DecimalEncoder)
                data_size = len(json_data.encode('utf-8'))
                total_size += data_size
                
                # 파이프라인에 명령 추가
                pipe.set(key, json_data)
                pipe.expire(key, Config.REDIS_TTL_CANDLES)  # 캔들 데이터 TTL 설정
                
                saved_count += 1
        
        # 파이프라인 실행 (배치 처리)
        pipe.execute()
        
        # Redis 메모리 사용량 조회
        try:
            info = redis_client.info('memory')
            used_memory = info.get('used_memory', 0)
            used_memory_mb = round(used_memory / 1024 / 1024, 2)
            maxmemory = info.get('maxmemory', 0)
            maxmemory_mb = round(maxmemory / 1024 / 1024, 2) if maxmemory > 0 else 0
            memory_usage_percent = round((used_memory / maxmemory * 100), 2) if maxmemory > 0 else 0
            
            # 전체 키 개수 확인 (모든 그룹 포함)
            all_keys = len(redis_client.keys("*")) if redis_client.keys("*") else 0
            
            print(f"✅ Redis 저장: {exchange_id} ({saved_count}개, {round(total_size/1024, 2)}KB)")
            print(f"📊 Redis 메모리: {used_memory_mb}MB / {maxmemory_mb}MB ({memory_usage_percent}%) | 전체 키: {all_keys}개")
        except Exception as e:
            print(f"✅ Redis 저장: {exchange_id} ({saved_count}개)")
        
        return True
        
    except Exception as e:
        print(f"❌ Redis 저장 실패: {e}")
        return False

def get_exchanges_version_cached():
    """exchanges_version을 한국 시간 오전 6시 기준으로 일일 갱신하여 캐싱"""
    global exchanges_version_cache
    
    # 한국 시간 기준 현재 시간 계산
    from datetime import datetime, timezone, timedelta
    kst = timezone(timedelta(hours=9))
    current_time_kst = datetime.now(kst)
    current_hour = current_time_kst.hour
    current_date = current_time_kst.strftime('%Y%m%d')
    
    # 캐시가 유효한지 확인 (같은 날짜이고 오전 6시 이후에 갱신된 경우)
    if (exchanges_version_cache["version"] is not None and 
        exchanges_version_cache["cache_date"] == current_date and
        exchanges_version_cache["last_updated"] is not None):
        
        print(f"📋 캐시된 exchanges_version 사용: {exchanges_version_cache['version']} (날짜: {current_date})")
        return exchanges_version_cache["version"]
    
    # 오전 6시 이전이면 이전 날짜의 캐시 사용 (배치가 아직 완료되지 않았을 수 있음)
    if current_hour < exchanges_version_cache["refresh_hour"]:
        if exchanges_version_cache["version"] is not None:
            print(f"📋 이전 날짜 캐시 사용: {exchanges_version_cache['version']} (현재 시간: {current_hour}시)")
            return exchanges_version_cache["version"]
    
    # 캐시가 만료되었거나 없으면 Firestore에서 조회
    try:
        print(f"🔄 exchanges_version 갱신 시작 (한국 시간: {current_time_kst.strftime('%Y-%m-%d %H:%M:%S')})")
        
        status_ref = db.collection('status')
        status_docs = status_ref.limit(1).stream()
        
        exchanges_version = None
        for doc in status_docs:
            data = doc.to_dict()
            exchanges_version = data.get('exchanges_version')
            break
        
        if exchanges_version is None:
            print(f"⚠️ exchanges_version을 찾을 수 없습니다.")
            # 이전 버전이 있으면 계속 사용
            if exchanges_version_cache["version"] is not None:
                print(f"🔄 이전 버전 계속 사용: {exchanges_version_cache['version']}")
                return exchanges_version_cache["version"]
            return None
        
        # exchanges_version이 변경되면 exchanges_data_cache와 exchanges_data_cache_compressed도 무효화
        if exchanges_version_cache["version"] != exchanges_version:
            global exchanges_data_cache, exchanges_data_cache_compressed
            print(f"🔄 exchanges_version 변경 감지: {exchanges_version_cache['version']} -> {exchanges_version}")
            print(f"🗑️ exchanges 컬렉션 캐시 무효화 (서버용 + 앱용)")
            # 서버용 캐시 무효화
            exchanges_data_cache["version"] = None
            exchanges_data_cache["data"] = {}
            exchanges_data_cache["last_updated"] = None
            exchanges_data_cache["cache_date"] = None
            # 앱용 캐시 무효화
            exchanges_data_cache_compressed["version"] = None
            exchanges_data_cache_compressed["compressed_data"] = None
            exchanges_data_cache_compressed["data_size"] = 0
            exchanges_data_cache_compressed["compressed_size"] = 0
            exchanges_data_cache_compressed["last_updated"] = None
            exchanges_data_cache_compressed["cache_date"] = None
        
        # 캐시 업데이트
        exchanges_version_cache["version"] = exchanges_version
        exchanges_version_cache["last_updated"] = time.time()
        exchanges_version_cache["cache_date"] = current_date
        
        print(f"✅ exchanges_version 캐시 갱신 완료: {exchanges_version} (날짜: {current_date})")
        print(f"📅 다음 갱신 예정: 내일 오전 6시 (24시간 후)")
        return exchanges_version
        
    except Exception as e:
        print(f"❌ exchanges_version 조회 실패: {e}")
        # 이전 버전이 있으면 계속 사용
        if exchanges_version_cache["version"] is not None:
            print(f"🔄 이전 버전 계속 사용: {exchanges_version_cache['version']}")
            return exchanges_version_cache["version"]
        return None

def _calculate_previous_date(date_str):
    """날짜 문자열(YYYYMMDD)에서 하루 전 날짜 계산"""
    try:
        from datetime import datetime, timedelta
        date_obj = datetime.strptime(date_str, '%Y%m%d')
        previous_date = date_obj - timedelta(days=1)
        return previous_date.strftime('%Y%m%d')
    except Exception as e:
        print(f"⚠️ 날짜 계산 실패: {e}")
        return None

def _load_exchanges_data_from_firestore(target_date):
    """exchanges 컬렉션에서 특정 날짜의 모든 거래소 데이터 로드 (서버용 + 앱용)"""
    global exchanges_data_cache, exchanges_data_cache_compressed
    
    try:
        print(f"🔄 exchanges 컬렉션 데이터 로드 시작 (timestamp: {target_date})")
        
        exchanges_ref = db.collection('exchanges')
        docs = exchanges_ref.where('timestamp', '==', target_date).stream()
        
        # 서버용 경량 데이터 (심볼 추출용)
        cached_data = {}
        # 앱용 전체 데이터 (모든 필드 포함)
        app_data = []
        
        for doc in docs:
            data = doc.to_dict()
            exchange_id = data.get('exchange_id')
            
            if exchange_id and exchange_id not in cached_data:
                # 서버용: tickers만 저장 (심볼 추출용)
                cached_data[exchange_id] = {
                    'exchange_id': exchange_id,
                    'tickers': data.get('tickers', {}),
                }
                
                # 앱용: 전체 데이터 저장 (모든 필드 포함)
                app_data.append({
                    'exchange_id': exchange_id,
                    'exchange_name': data.get('exchange_name', ''),
                    'exchange_image': data.get('exchange_image', ''),
                    'exchange_country': data.get('exchange_country', ''),
                    'exchange_url': data.get('exchange_url', ''),
                    'trust_score_rank': data.get('trust_score_rank', 0),
                    'source': data.get('source', 'coingecko'),
                    'tickers': data.get('tickers', {}),  # tickers 내부에도 모든 필드 포함
                })
                
                print(f"📊 {exchange_id}: {len(cached_data[exchange_id]['tickers'])}개 심볼 로드 완료")
        
        # 서버용 캐시 업데이트 (경량 버전)
        exchanges_data_cache["version"] = target_date
        exchanges_data_cache["data"] = cached_data
        exchanges_data_cache["last_updated"] = time.time()
        exchanges_data_cache["cache_date"] = target_date
        
        # 앱용 압축 데이터 생성
        try:
            # JSON 문자열로 변환
            json_str = json.dumps(app_data, ensure_ascii=False)
            original_size = len(json_str.encode('utf-8'))
            
            # gzip 압축
            compressed_bytes = gzip.compress(json_str.encode('utf-8'))
            compressed_size = len(compressed_bytes)
            
            # base64 인코딩 (HTTP 전송용)
            compressed_b64 = base64.b64encode(compressed_bytes).decode('utf-8')
            
            # 앱용 캐시 업데이트
            exchanges_data_cache_compressed["version"] = target_date
            exchanges_data_cache_compressed["compressed_data"] = compressed_b64
            exchanges_data_cache_compressed["data_size"] = original_size
            exchanges_data_cache_compressed["compressed_size"] = compressed_size
            exchanges_data_cache_compressed["last_updated"] = time.time()
            exchanges_data_cache_compressed["cache_date"] = target_date
            
            compression_ratio = (1 - compressed_size / original_size) * 100 if original_size > 0 else 0
            print(f"✅ exchanges 컬렉션 데이터 캐시 완료: {len(cached_data)}개 거래소")
            print(f"📦 앱용 압축 데이터: {original_size / 1024:.2f}KB -> {compressed_size / 1024:.2f}KB (압축률: {compression_ratio:.1f}%)")
        except Exception as e:
            print(f"⚠️ 앱용 압축 데이터 생성 실패: {e}")
        
        return cached_data
        
    except Exception as e:
        print(f"❌ exchanges 컬렉션 데이터 로드 실패: {e}")
        return None

def get_exchange_symbols(exchange_id):
    """지정된 거래소의 심볼 목록 조회 (exchanges 컬렉션 데이터 캐싱 버전)"""
    global exchanges_data_cache
    
    symbols = []
    symbol_info = {}  # symbol -> (base, target) 매핑
    
    try:
        # 1. 캐시된 exchanges_version 사용
        exchanges_version = get_exchanges_version_cached()
        
        if exchanges_version is None:
            print(f"⚠️ {exchange_id}: exchanges_version을 가져올 수 없습니다.")
            return symbols, symbol_info
        
        # 2. exchanges_version - 1일 계산
        target_date = _calculate_previous_date(exchanges_version)
        if target_date is None:
            print(f"⚠️ {exchange_id}: 날짜 계산 실패")
            return symbols, symbol_info
        
        # 3. 캐시 확인 (exchanges_version이 변경되었거나 캐시가 없으면 새로 로드)
        cache_valid = (
            exchanges_data_cache["version"] == target_date and
            exchanges_data_cache["data"] and
            exchange_id in exchanges_data_cache["data"]
        )
        
        if not cache_valid:
            # 캐시된 데이터 로드 또는 새로 조회
            cached_data = _load_exchanges_data_from_firestore(target_date)
            
            if cached_data is None:
                print(f"⚠️ {exchange_id}: exchanges 컬렉션 데이터 로드 실패")
                return symbols, symbol_info
            
            if exchange_id not in cached_data:
                print(f"⚠️ {exchange_id}: 캐시된 데이터에 거래소가 없습니다.")
                return symbols, symbol_info
        else:
            print(f"📋 {exchange_id}: 캐시된 exchanges 데이터 사용 (timestamp: {target_date})")
            cached_data = exchanges_data_cache["data"]
        
        # 4. 캐시에서 거래소 데이터 가져오기
        exchange_data = cached_data.get(exchange_id)
        if not exchange_data:
            print(f"⚠️ {exchange_id}: 거래소 데이터가 없습니다.")
            return symbols, symbol_info
        
        all_tickers = exchange_data.get('tickers', {})
        
        if not all_tickers:
            print(f"⚠️ {exchange_id}: tickers 데이터가 없습니다.")
            return symbols, symbol_info
        
        print(f"📈 {exchange_id}: 총 {len(all_tickers)}개 심볼")
        
        # 5. 심볼 데이터 처리 및 중복 제거
        processed_symbols = set()  # 중복 제거용
        
        for symbol, ticker_data in all_tickers.items():
            base = ticker_data.get('base')
            target = ticker_data.get('target')
            
            if base and target:
                # 3그룹 거래소별 심볼 형식에 맞게 구성
                if exchange_id == 'upbit':
                    # Upbit: KRW-BTC 형식 (target-base 순서)
                    formatted_symbol = f"{target.upper()}-{base.upper()}"
                elif exchange_id == 'kraken':
                    # Kraken: XXBTZUSD 형식 (basetarget 대문자)
                    formatted_symbol = f"{base.upper()}{target.upper()}"
                elif exchange_id in ['bingx']:
                    # BingX: base-target 형식 (예: BTC-USDT)
                    formatted_symbol = f"{base.upper()}-{target.upper()}"
                elif exchange_id in ['binance', 'bybit_spot', 'mxc', 'bitget']:
                    # Binance, Bybit Spot, MXC, Bitget: basetarget 대문자 형식 (예: BTCUSDT)
                    formatted_symbol = f"{base.upper()}{target.upper()}"
                elif exchange_id == 'bithumb':
                    # Bithumb: base_target 형식 (예: BTC_KRW)
                    formatted_symbol = f"{base.upper()}_{target.upper()}"
                else:
                    # 기본: base_target 형식 (gate, bitmart, digifinex, poloniex, lbank)
                    formatted_symbol = f"{base.upper()}_{target.upper()}"
                
                # 중복 제거
                if formatted_symbol not in processed_symbols:
                    processed_symbols.add(formatted_symbol)
                    symbols.append(formatted_symbol)
                    symbol_info[formatted_symbol] = (base.upper(), target.upper())
        
        print(f"✅ {exchange_id}: {len(symbols)}개 고유 심볼 처리 완료")
        return symbols, symbol_info
        
    except Exception as e:
        print(f"❌ {exchange_id} 심볼 조회 실패: {e}")
        return [], {}

async def fetch_exchange_candles_async(exchange, symbols, symbol_info, max_concurrent=None):
    """거래소별 비동기 처리 통합 함수"""
    if max_concurrent is None:
        max_concurrent = Config.MAX_CONCURRENT.get(exchange, Config.DEFAULT_CONCURRENT)
    
    # 3그룹 거래소별 처리 함수 매핑
    exchange_handlers = {
        'gate': _fetch_gate_candles_async_generic,
        'kraken': _fetch_kraken_candles_async_generic,
        'bitmart': _fetch_bitmart_candles_async_generic,
        'digifinex': _fetch_digifinex_candles_async_generic,
        'mxc': _fetch_mxc_candles_async_generic,
        'upbit': _fetch_upbit_candles_async_generic,
        'lbank': _fetch_lbank_candles_async_generic,
        'poloniex': _fetch_poloniex_candles_async_generic,
        'binance': _fetch_candles_async_generic,
        'bybit_spot': _fetch_bybit_candles_async_generic,
        'bithumb': _fetch_bithumb_candles_async_generic,
        'bingx': _fetch_bingx_candles_async_generic,
        'bitget': _fetch_bitget_candles_async_generic
    }
    
    handler = exchange_handlers.get(exchange)
    if handler:
        return await handler(symbols, symbol_info, max_concurrent)
    else:
        print(f"⚠️ {exchange}는 지원되지 않는 거래소입니다.")
        return []

# 거래소별 비동기 처리 구현 (3그룹)
async def _fetch_gate_candles_async_generic(symbols, symbol_info, max_concurrent):
    """Gate.io 비동기 처리 (리팩토링됨)"""
    client = ExchangeAPIClient("gate", max_concurrent)
    
    async def fetch_single(session, symbol):
        url = f"{Config.API_URLS['gate']}?currency_pair={symbol}&interval=1m&limit=10"
        try:
            async with session.get(url, timeout=Config.API_TIMEOUT) as response:
                if ExchangeResponseHandler.handle_http_error(response, symbol, "gate"):
                    return None
                
                data = await response.json()
                if not isinstance(data, list):
                    print(f"⚠️ {symbol} gate: 예상치 못한 응답 형식 - {type(data)}")
                    return None
                
                if not ExchangeDataValidator.validate_candle_data(data, symbol, "gate"):
                    return None
                
                # 최신 10개만 추출
                candles = data[-10:] if len(data) > 10 else data
                base, target = symbol_info.get(symbol, (symbol[:-4].upper(), symbol[-4:].upper()))
                return CandleDataBuilder.create_candle_result("gate", symbol, candles, base, target, data_format="array")
                
        except asyncio.TimeoutError:
            ExchangeResponseHandler.handle_timeout_error(symbol, "gate")
            return None
        except Exception as e:
            ExchangeResponseHandler.handle_general_error(symbol, "gate", e)
            return None
    
    return await client.process_symbols(symbols, lambda session, symbol: client.fetch_with_semaphore(session, symbol, fetch_single, Config.REQUEST_DELAY))

async def _fetch_bitmart_candles_async_generic(symbols, symbol_info, max_concurrent):
    """Bitmart 비동기 처리 (리팩토링됨)"""
    client = ExchangeAPIClient("bitmart", max_concurrent)
    
    async def fetch_single(session, symbol):
        url = f"{Config.API_URLS['bitmart']}?symbol={symbol}&step=1&limit=10"
        try:
            async with session.get(url, timeout=Config.API_TIMEOUT) as response:
                if ExchangeResponseHandler.handle_http_error(response, symbol, "bitmart"):
                    return None
                
                data = await response.json()
                if not ExchangeDataValidator.validate_api_response(data, symbol, "bitmart", {'code': 1000}):
                    return None
                
                candles = data.get('data', [])
                if not ExchangeDataValidator.validate_candle_data(candles, symbol, "bitmart"):
                    return None
                
                # Bitmart은 최신 데이터가 배열의 첫 번째에 있으므로, 최신 10개만 추출
                # 순서를 뒤집어서 오래된 순서로 정렬 (일관성을 위해)
                candles = candles[:10] if len(candles) > 10 else candles
                candles.reverse()  # 오래된 순서로 정렬
                base, target = symbol_info.get(symbol, (symbol[:-4].upper(), symbol[-4:].upper()))
                return CandleDataBuilder.create_candle_result("bitmart", symbol, candles, base, target, data_format="object")
                
        except asyncio.TimeoutError:
            ExchangeResponseHandler.handle_timeout_error(symbol, "bitmart")
            return None
        except Exception as e:
            ExchangeResponseHandler.handle_general_error(symbol, "bitmart", e)
            return None
    
    return await client.process_symbols(symbols, lambda session, symbol: client.fetch_with_semaphore(session, symbol, fetch_single, Config.REQUEST_DELAY))

async def _fetch_kraken_candles_async_generic(symbols, symbol_info, max_concurrent):
    """Kraken 비동기 처리"""
    client = ExchangeAPIClient("kraken", max_concurrent)
    
    async def fetch_single(session, symbol):
        # Kraken은 limit 파라미터가 없지만, since를 지정하여 최근 데이터 제한
        import time
        since = int(time.time() - 600)  # 최근 10분 전부터 (10개 분 캔들)
        url = f"{Config.API_URLS['kraken']}?pair={symbol}&interval=1&since={since}"
        try:
            async with session.get(url, timeout=Config.API_TIMEOUT) as response:
                if ExchangeResponseHandler.handle_http_error(response, symbol, "kraken"):
                    return None
                
                data = await response.json()
                if not ExchangeDataValidator.validate_api_response(data, symbol, "kraken", {'error': []}):
                    return None
                
                candles = data.get('result', {}).get(symbol, [])
                # 최소 2개 이상, 최대 10개만 사용
                if not ExchangeDataValidator.validate_candle_data(candles, symbol, "kraken", min_count=2):
                    return None
                
                # 최신 10개만 사용 (Kraken은 과거 데이터부터 반환하므로 마지막 10개)
                candles = candles[-10:] if len(candles) > 10 else candles
                base, target = symbol_info.get(symbol, (symbol[:-4].upper(), symbol[-4:].upper()))
                return CandleDataBuilder.create_candle_result("kraken", symbol, candles, base, target, data_format="array")
                
        except asyncio.TimeoutError:
            ExchangeResponseHandler.handle_timeout_error(symbol, "kraken")
            return None
        except Exception as e:
            ExchangeResponseHandler.handle_general_error(symbol, "kraken", e)
            return None
    
    return await client.process_symbols(symbols, lambda session, symbol: client.fetch_with_semaphore(session, symbol, fetch_single, Config.REQUEST_DELAY))

async def _fetch_mxc_candles_async_generic(symbols, symbol_info, max_concurrent):
    """MXC 비동기 처리 (리팩토링됨)"""
    client = ExchangeAPIClient("mxc", max_concurrent)
    
    async def fetch_single(session, symbol):
        url = f"{Config.API_URLS['mxc']}?symbol={symbol}&interval=1m&limit=10"
        try:
            async with session.get(url, timeout=Config.API_TIMEOUT) as response:
                if ExchangeResponseHandler.handle_http_error(response, symbol, "mxc"):
                    return None
                
                data = await response.json()
                if not ExchangeDataValidator.validate_candle_data(data, symbol, "mxc"):
                    return None
                
                # 최신 10개만 추출
                candles = data[-10:] if len(data) > 10 else data
                base, target = symbol_info.get(symbol, (symbol[:-4].upper(), symbol[-4:].upper()))
                return CandleDataBuilder.create_candle_result("mxc", symbol, candles, base, target)
                
        except asyncio.TimeoutError:
            ExchangeResponseHandler.handle_timeout_error(symbol, "mxc")
            return None
        except Exception as e:
            ExchangeResponseHandler.handle_general_error(symbol, "mxc", e)
            return None
    
    return await client.process_symbols(symbols, lambda session, symbol: client.fetch_with_semaphore(session, symbol, fetch_single, Config.REQUEST_DELAY))

async def _fetch_digifinex_candles_async_generic(symbols, symbol_info, max_concurrent):
    """Digifinex 비동기 처리"""
    client = ExchangeAPIClient("digifinex", max_concurrent)
    
    async def fetch_single(session, symbol):
        url = f"{Config.API_URLS['digifinex']}?symbol={symbol}&period=1&limit=10"
        try:
            async with session.get(url, timeout=Config.API_TIMEOUT) as response:
                if ExchangeResponseHandler.handle_http_error(response, symbol, "digifinex"):
                    return None
                
                data = await response.json()
                if not ExchangeDataValidator.validate_api_response(data, symbol, "digifinex", {'code': 0}):
                    return None
                
                candles = data.get('data', [])
                if not ExchangeDataValidator.validate_candle_data(candles, symbol, "digifinex"):
                    return None
                
                # 최신 10개만 추출
                candles = candles[-10:] if len(candles) > 10 else candles
                base, target = symbol_info.get(symbol, (symbol[:-4].upper(), symbol[-4:].upper()))
                return CandleDataBuilder.create_candle_result("digifinex", symbol, candles, base, target, data_format="object")
                
        except asyncio.TimeoutError:
            ExchangeResponseHandler.handle_timeout_error(symbol, "digifinex")
            return None
        except Exception as e:
            ExchangeResponseHandler.handle_general_error(symbol, "digifinex", e)
            return None
    
    return await client.process_symbols(symbols, lambda session, symbol: client.fetch_with_semaphore(session, symbol, fetch_single, Config.REQUEST_DELAY))

async def _fetch_upbit_candles_async_generic(symbols, symbol_info, max_concurrent):
    """Upbit 비동기 처리"""
    client = ExchangeAPIClient("upbit", max_concurrent)
    
    async def fetch_single(session, symbol):
        url = f"{Config.API_URLS['upbit']}?market={symbol}&count=10"
        try:
            async with session.get(url, timeout=Config.API_TIMEOUT) as response:
                if ExchangeResponseHandler.handle_http_error(response, symbol, "upbit"):
                    return None
                
                data = await response.json()
                if not isinstance(data, list):
                    print(f"⚠️ {symbol} upbit: 예상치 못한 응답 형식 - {type(data)}")
                    return None
                
                if not ExchangeDataValidator.validate_candle_data(data, symbol, "upbit"):
                    return None
                
                # 최신 10개만 추출 (Upbit은 최신 데이터가 앞에 있으므로 뒤집기)
                candles = data[:10] if len(data) > 10 else data
                candles.reverse()  # 오래된 순서로 정렬
                base, target = symbol_info.get(symbol, (symbol[:-4].upper(), symbol[-4:].upper()))
                return CandleDataBuilder.create_candle_result("upbit", symbol, candles, base, target, data_format="object")
                
        except asyncio.TimeoutError:
            ExchangeResponseHandler.handle_timeout_error(symbol, "upbit")
            return None
        except Exception as e:
            ExchangeResponseHandler.handle_general_error(symbol, "upbit", e)
            return None
    
    return await client.process_symbols(symbols, lambda session, symbol: client.fetch_with_semaphore(session, symbol, fetch_single, Config.REQUEST_DELAY))

async def _fetch_poloniex_candles_async_generic(symbols, symbol_info, max_concurrent):
    """Poloniex 비동기 처리"""
    client = ExchangeAPIClient("poloniex", max_concurrent)
    
    async def fetch_single(session, symbol):
        url = f"{Config.API_URLS['poloniex']}/{symbol}/candles?interval=MINUTE_1&limit=10"
        try:
            async with session.get(url, timeout=Config.API_TIMEOUT) as response:
                if ExchangeResponseHandler.handle_http_error(response, symbol, "poloniex"):
                    return None
                
                data = await response.json()
                if not isinstance(data, list):
                    print(f"⚠️ {symbol} poloniex: 예상치 못한 응답 형식 - {type(data)}")
                    return None
                
                if not ExchangeDataValidator.validate_candle_data(data, symbol, "poloniex"):
                    return None
                
                # 최신 10개만 추출
                candles = data[-10:] if len(data) > 10 else data
                base, target = symbol_info.get(symbol, (symbol[:-4].upper(), symbol[-4:].upper()))
                return CandleDataBuilder.create_candle_result("poloniex", symbol, candles, base, target)
                
        except asyncio.TimeoutError:
            ExchangeResponseHandler.handle_timeout_error(symbol, "poloniex")
            return None
        except Exception as e:
            ExchangeResponseHandler.handle_general_error(symbol, "poloniex", e)
            return None
    
    return await client.process_symbols(symbols, lambda session, symbol: client.fetch_with_semaphore(session, symbol, fetch_single, Config.REQUEST_DELAY))

async def _fetch_lbank_candles_async_generic(symbols, symbol_info, max_concurrent):
    """LBank 비동기 처리"""
    client = ExchangeAPIClient("lbank", max_concurrent)
    
    async def fetch_single(session, symbol):
        import time
        current_timestamp = int(time.time() * 1000)  # 밀리초 단위 Unix timestamp
        url = f"{Config.API_URLS['lbank']}?symbol={symbol}&size=10&type=minute1&time={current_timestamp}"
        try:
            async with session.get(url, timeout=Config.API_TIMEOUT) as response:
                if ExchangeResponseHandler.handle_http_error(response, symbol, "lbank"):
                    return None
                
                data = await response.json()
                if not ExchangeDataValidator.validate_api_response(data, symbol, "lbank", {'result': 'true'}):
                    return None
                
                candles = data.get('data', [])
                if not ExchangeDataValidator.validate_candle_data(candles, symbol, "lbank"):
                    return None
                
                # 최신 10개만 추출
                candles = candles[-10:] if len(candles) > 10 else candles
                base, target = symbol_info.get(symbol, (symbol[:-4].upper(), symbol[-4:].upper()))
                return CandleDataBuilder.create_candle_result("lbank", symbol, candles, base, target, data_format="object")
                
        except asyncio.TimeoutError:
            ExchangeResponseHandler.handle_timeout_error(symbol, "lbank")
            return None
        except Exception as e:
            ExchangeResponseHandler.handle_general_error(symbol, "lbank", e)
            return None
    
    return await client.process_symbols(symbols, lambda session, symbol: client.fetch_with_semaphore(session, symbol, fetch_single, Config.REQUEST_DELAY))

async def _fetch_candles_async_generic(symbols, symbol_info, max_concurrent):
    """Binance 스타일 비동기 처리 (리팩토링됨)"""
    client = ExchangeAPIClient("binance", max_concurrent)
    
    async def fetch_single(session, symbol):
        url = f"{Config.API_URLS['binance']}?symbol={symbol}&interval=1m&limit=10"
        try:
            async with session.get(url, timeout=Config.API_TIMEOUT) as response:
                if ExchangeResponseHandler.handle_http_error(response, symbol, "binance"):
                    return None
                
                data = await response.json()
                if not ExchangeDataValidator.validate_candle_data(data, symbol, "binance"):
                    return None
                
                # 최신 10개만 추출 (이미 limit=10으로 요청했지만 안전을 위해)
                candles = data[-10:] if len(data) > 10 else data
                base, target = symbol_info.get(symbol, (symbol[:-4].upper(), symbol[-4:].upper()))
                return CandleDataBuilder.create_candle_result("binance", symbol, candles, base, target)
                
        except asyncio.TimeoutError:
            ExchangeResponseHandler.handle_timeout_error(symbol, "binance")
            return None
        except Exception as e:
            ExchangeResponseHandler.handle_general_error(symbol, "binance", e)
            return None
    
    return await client.process_symbols(symbols, lambda session, symbol: client.fetch_with_semaphore(session, symbol, fetch_single, Config.REQUEST_DELAY))

async def _fetch_bybit_candles_async_generic(symbols, symbol_info, max_concurrent):
    """Bybit 비동기 처리 (리팩토링됨)"""
    client = ExchangeAPIClient("bybit_spot", max_concurrent)
    
    async def fetch_single(session, symbol):
        url = f"{Config.API_URLS['bybit']}?category=spot&symbol={symbol}&interval=1&limit=10"
        try:
            async with session.get(url, timeout=Config.API_TIMEOUT) as response:
                if ExchangeResponseHandler.handle_http_error(response, symbol, "bybit"):
                    return None
                
                data = await response.json()
                if not ExchangeDataValidator.validate_api_response(data, symbol, "bybit", {'retCode': 0}):
                    return None
                
                candles = data.get('result', {}).get('list', [])
                if not ExchangeDataValidator.validate_candle_data(candles, symbol, "bybit"):
                    return None
                
                # 최신 10개만 추출
                candles = candles[-10:] if len(candles) > 10 else candles
                base, target = symbol_info.get(symbol, (symbol[:-4].upper(), symbol[-4:].upper()))
                return CandleDataBuilder.create_candle_result("bybit_spot", symbol, candles, base, target)
                
        except asyncio.TimeoutError:
            ExchangeResponseHandler.handle_timeout_error(symbol, "bybit")
            return None
        except Exception as e:
            ExchangeResponseHandler.handle_general_error(symbol, "bybit", e)
            return None
    
    return await client.process_symbols(symbols, lambda session, symbol: client.fetch_with_semaphore(session, symbol, fetch_single, Config.REQUEST_DELAY))

async def _fetch_bithumb_candles_async_generic(symbols, symbol_info, max_concurrent):
    """Bithumb 비동기 처리"""
    client = ExchangeAPIClient("bithumb", max_concurrent)
    
    async def fetch_single(session, symbol):
        url = f"{Config.API_URLS['bithumb']}/{symbol}/1m?count=10"
        try:
            async with session.get(url, timeout=Config.API_TIMEOUT) as response:
                if ExchangeResponseHandler.handle_http_error(response, symbol, "bithumb"):
                    return None
                
                data = await response.json()
                if not ExchangeDataValidator.validate_api_response(data, symbol, "bithumb", {'status': '0000'}):
                    return None
                
                candles = data.get('data', [])
                if not ExchangeDataValidator.validate_candle_data(candles, symbol, "bithumb"):
                    return None
                
                # 최신 10개만 추출
                candles = candles[-10:] if len(candles) > 10 else candles
                base, target = symbol_info.get(symbol, (symbol[:-4].upper(), symbol[-4:].upper()))
                return CandleDataBuilder.create_candle_result("bithumb", symbol, candles, base, target, data_format="object")
                
        except asyncio.TimeoutError:
            ExchangeResponseHandler.handle_timeout_error(symbol, "bithumb")
            return None
        except Exception as e:
            ExchangeResponseHandler.handle_general_error(symbol, "bithumb", e)
            return None
    
    return await client.process_symbols(symbols, lambda session, symbol: client.fetch_with_semaphore(session, symbol, fetch_single, Config.REQUEST_DELAY))

async def _fetch_bingx_candles_async_generic(symbols, symbol_info, max_concurrent):
    """BingX 비동기 처리 (리팩토링됨)"""
    client = ExchangeAPIClient("bingx", max_concurrent)
    
    async def fetch_single(session, symbol):
        url = f"{Config.API_URLS['bingx']}?symbol={symbol}&interval=1m&limit=10"
        try:
            async with session.get(url, timeout=Config.API_TIMEOUT) as response:
                if ExchangeResponseHandler.handle_http_error(response, symbol, "bingx"):
                    return None
                
                data = await response.json()
                if not ExchangeDataValidator.validate_api_response(data, symbol, "bingx", {'code': 0}):
                    return None
                
                candles = data.get('data', [])
                if not ExchangeDataValidator.validate_candle_data(candles, symbol, "bingx"):
                    return None
                
                # BingX는 최신 데이터가 배열의 첫 번째에 있으므로, 최신 10개만 추출
                # 순서를 뒤집어서 오래된 순서로 정렬 (일관성을 위해)
                candles = candles[:10] if len(candles) > 10 else candles
                candles.reverse()  # 오래된 순서로 정렬
                base, target = symbol_info.get(symbol, (symbol[:-4].upper(), symbol[-4:].upper()))
                return CandleDataBuilder.create_candle_result("bingx", symbol, candles, base, target, data_format="object")
                
        except asyncio.TimeoutError:
            ExchangeResponseHandler.handle_timeout_error(symbol, "bingx")
            return None
        except Exception as e:
            ExchangeResponseHandler.handle_general_error(symbol, "bingx", e)
            return None
    
    return await client.process_symbols(symbols, lambda session, symbol: client.fetch_with_semaphore(session, symbol, fetch_single, Config.REQUEST_DELAY))

async def _fetch_bitget_candles_async_generic(symbols, symbol_info, max_concurrent):
    """Bitget 비동기 처리"""
    client = ExchangeAPIClient("bitget", max_concurrent)
    
    async def fetch_single(session, symbol):
        url = f"{Config.API_URLS['bitget']}?symbol={symbol}&granularity=1min&limit=10"
        try:
            async with session.get(url, timeout=Config.API_TIMEOUT) as response:
                if ExchangeResponseHandler.handle_http_error(response, symbol, "bitget"):
                    return None
                
                data = await response.json()
                if not ExchangeDataValidator.validate_api_response(data, symbol, "bitget", {'code': '00000'}):
                    return None
                
                candles = data.get('data', [])
                if not ExchangeDataValidator.validate_candle_data(candles, symbol, "bitget"):
                    return None
                
                # 최신 10개만 추출
                candles = candles[-10:] if len(candles) > 10 else candles
                base, target = symbol_info.get(symbol, (symbol[:-4].upper(), symbol[-4:].upper()))
                return CandleDataBuilder.create_candle_result("bitget", symbol, candles, base, target, data_format="object")
                
        except asyncio.TimeoutError:
            ExchangeResponseHandler.handle_timeout_error(symbol, "bitget")
            return None
        except Exception as e:
            ExchangeResponseHandler.handle_general_error(symbol, "bitget", e)
            return None
    
    return await client.process_symbols(symbols, lambda session, symbol: client.fetch_with_semaphore(session, symbol, fetch_single, Config.REQUEST_DELAY))

# 거래소 실행 함수
async def fetch_single_exchange_async(exchange_name, max_retries=3):
    """단일 거래소 실행 (개별 저장 및 오류 처리) - 재시도 로직 포함 + 싱크 처리"""
    server_group_id = get_server_group_id()
    
    # 공통 거래소인 경우 싱크 딜레이 계산 및 대기 (내부에서 대기 처리)
    if exchange_name in Config.COMMON_EXCHANGES:
        await calculate_sync_delay(exchange_name, server_group_id)
    
    # 시작 시점 저장 (공통 거래소인 경우)
    start_time = time.time()
    if exchange_name in Config.COMMON_EXCHANGES:
        save_start_time(exchange_name, server_group_id, start_time)
    
    print(f"🚀 {exchange_name.upper()} 시작 (서버{server_group_id})")
    
    current_time = time.strftime('%Y-%m-%d %H:%M:%S')
    
    # 거래소별 심볼 조회
    symbols, symbol_info = get_exchange_symbols(exchange_name)
    
    if len(symbols) == 0:
        print(f"⚠️ {exchange_name} 심볼 없음")
        # 상태 업데이트
        data_collection_status["exchanges_status"][exchange_name] = {
            "exchange_id": exchange_name,
            "last_run": current_time,
            "symbols_count": 0,
            "success": False,
            "error_message": "심볼 없음",
            "latest_candle_times": []
        }
        return
        
    # 재시도 로직
    results = []
    error_message = None
    
    for attempt in range(max_retries):
        try:
            # 거래소별 비동기 처리 (통합 함수 사용)
            results = await fetch_exchange_candles_async(exchange_name, symbols[:], symbol_info)
            
            if len(results) > 0:
                elapsed_time = time.time() - start_time
                print(f"✅ {exchange_name}: {len(results)}개 심볼 수집 완료 ({elapsed_time:.2f}초)")
                break
            else:
                if attempt < max_retries - 1:
                    print(f"⚠️ {exchange_name} 재시도 {attempt + 1}/{max_retries}")
                    await asyncio.sleep(5)
                    continue
                else:
                    print(f"❌ {exchange_name} 실패")
                    error_message = "데이터 수집 실패"
                    return
            
        except Exception as e:
            if attempt < max_retries - 1:
                print(f"⚠️ {exchange_name} 오류 재시도")
                await asyncio.sleep(5)
                continue
            else:
                print(f"❌ {exchange_name} 실패: {e}")
                error_message = str(e)
                return
    
    exchange_time = time.time() - start_time
    print(f"⏱️ {exchange_name}: {round(exchange_time, 2)}초")
    
    # 거래소별 결과를 Redis에 저장
    save_success = False
    if len(results) > 0:
        try:
            save_to_redis(exchange_name, results)
            save_success = True
        except Exception as e:
            print(f"❌ {exchange_name} 저장 실패: {e}")
            error_message = f"저장 실패: {e}"
    
    # 공통 거래소인 경우 완료 시간 저장 (다음 사이클 참고용)
    if exchange_name in Config.COMMON_EXCHANGES and save_success:
        save_completion_time(exchange_name, server_group_id, exchange_time)
    
    # 캔들 시간 정보 추출
    latest_candle_times = []
    if results and save_success:
        latest_candle_times = extract_candle_time_info(exchange_name, results)
    
    # 상태 업데이트
    data_collection_status["exchanges_status"][exchange_name] = {
        "exchange_id": exchange_name,
        "last_run": current_time,
        "symbols_count": len(results) if results else 0,
        "success": len(results) > 0 and save_success,
        "error_message": error_message,
        "latest_candle_times": latest_candle_times
    }

async def run_data_collection_cycle():
    """데이터 수집 사이클 실행 (1분 간격 반복)"""
    global data_collection_status
    
    cycle_count = 0
    
    try:
        data_collection_status["is_running"] = True
        
        while True:
            cycle_count += 1
            current_time = time.strftime('%Y-%m-%d %H:%M:%S')
            
            print(f"\n🔄 사이클 #{cycle_count} 시작")
            
            # 상태 업데이트
            data_collection_status["cycle_count"] = cycle_count
            data_collection_status["last_cycle"] = current_time
            data_collection_status["last_update"] = current_time
            
            # 모든 거래소를 동시에 실행
            exchanges = Config.EXCHANGES
            print(f"🚀 {len(exchanges)}개 거래소 실행: {', '.join(exchanges)}")
            
            # 모든 거래소를 동시에 실행하는 태스크 생성
            tasks = []
            for exchange in exchanges:
                task = asyncio.create_task(fetch_single_exchange_async(exchange))
                tasks.append(task)
            
            # 모든 거래소 실행 완료 대기
            try:
                await asyncio.gather(*tasks)
                print(f"✅ 완료")
            except Exception as e:
                print(f"❌ 오류: {e}")
            
            print(f"⏳ 5초 대기...")
            
            # 5초 대기
            await asyncio.sleep(5)
            
    except KeyboardInterrupt:
        print(f"\n🛑 중단됨 (총 {cycle_count}회)")
        data_collection_status["is_running"] = False
    except Exception as e:
        print(f"\n❌ 오류: {e} (총 {cycle_count}회)")
        data_collection_status["is_running"] = False

# 서버 시작
if __name__ == "__main__":
    import uvicorn
    
    # Redis 초기화
    print("🔄 Redis 연결 시도 중...")
    initialize_redis()
    
    print(f"🚀 3그룹 FastAPI 서버 시작: http://{Config.SERVER_HOST}:{Config.SERVER_PORT}")
    print(f"📊 API 엔드포인트 (v3):")
    print(f"  GET  /health                              # 헬스 체크")
    print(f"  GET  /api/v3/exchanges                     # 3그룹 거래소 목록")
    print(f"  GET  /api/v3/exchanges/{{exchange_id}}       # 3그룹 거래소 데이터")
    print(f"  GET  /api/v3/exchanges/{{exchange_id}}?base=BTC&target=USDT  # 특정 심볼")
    print(f"  GET  /api/v3/exchanges/all                 # 모든 3그룹 거래소 데이터")
    print(f"  GET  /api/v3/exchanges/data                # 앱용 exchanges 컬렉션 압축 데이터")
    print(f"  POST /api/v3/exchanges/{{exchange_id}}/update  # 3그룹 거래소 수동 업데이트")
    print(f"  POST /api/v3/notifications/subscribe       # 알림 구독 정보 저장 (Redis)")
    print(f"  GET  /api/v3/notifications/subscriptions/{{userId}}  # 사용자 알림 구독 목록 조회")
    print(f"  DELETE /api/v3/notifications/unsubscribe   # 알림 구독 정보 삭제")
    print(f"  GET  /api/v3/status/collection             # 데이터 수집 상태 조회 (캔들 시간 포함)")
    print(f"  GET  /api/v3/status/redis                  # Redis 상태 및 데이터 현황")
    print(f"  GET  /api/v3/status/candles/{{exchange_id}}  # 특정 거래소 캔들 시간 정보")
    print(f"📈 자동 데이터 수집: 사이클 완료 후 5초 대기")
    print(f"📦 exchanges 컬렉션 캐시: 한국 시간 6시에 자동 갱신 (서버용 경량 + 앱용 압축)")
    print(f"🔔 알림 체크: 1분마다 자동 실행")
    
    # 백그라운드에서 데이터 수집 사이클 시작
    async def run_notification_checker():
        """알림 체크 백그라운드 작업 (1분마다 실행, SCAN 기반 비블로킹 방식)"""
        # 병렬 처리 워커 수 (환경변수로 설정 가능, 기본값 10)
        max_workers = int(os.getenv('NOTIFICATION_CHECKER_WORKERS', '10'))
        notification_checker = NotificationChecker(redis_client, db, max_workers=max_workers)
        
        while True:
            try:
                await asyncio.sleep(60)  # 1분 대기
                # 동기 함수를 비동기로 실행
                await asyncio.to_thread(notification_checker.check_notifications)
                # 오래된 전송 기록 정리 (1시간마다)
                await asyncio.to_thread(notification_checker.clear_sent_notifications, 3600)
            except Exception as e:
                print(f"❌ 알림 체크 작업 중 오류: {e}")
                await asyncio.sleep(60)  # 오류 발생 시에도 1분 후 재시도
    
    async def run_server_with_data_collection():
        # 데이터 수집 사이클을 백그라운드에서 시작
        data_collection_task = asyncio.create_task(run_data_collection_cycle())
        # 알림 체크 작업을 백그라운드에서 시작
        notification_check_task = asyncio.create_task(run_notification_checker())
        
        try:
            # FastAPI 서버 실행
            log_level = os.getenv('LOG_LEVEL', 'info')
            config = uvicorn.Config(app, host=Config.SERVER_HOST, port=Config.SERVER_PORT, log_level=log_level)
            server = uvicorn.Server(config)
            await server.serve()
        except KeyboardInterrupt:
            print("\n🛑 서버가 중단되었습니다.")
            # 데이터 수집 태스크 취소
            data_collection_task.cancel()
            # 알림 체크 태스크 취소
            notification_check_task.cancel()
    
    # 서버 실행
    asyncio.run(run_server_with_data_collection())

