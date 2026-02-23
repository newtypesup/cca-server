"""
거래소별 API 호출 공통 유틸리티 모듈
- 중복되는 코드 패턴 통합
- 공통 에러 처리 및 응답 구조 생성
"""

import asyncio
import aiohttp
from typing import Dict, List, Optional, Any, Callable


def format_float_safely(value):
    """float 값을 안전하게 문자열로 변환 (과학적 표기법 방지)"""
    if isinstance(value, float):
        # 매우 작은 수는 0으로 처리
        if abs(value) < 1e-10:
            return 0.0
        # 과학적 표기법 방지 - 최대 12자리 소수점
        formatted = f"{value:.12f}"
        # 불필요한 0 제거
        if '.' in formatted:
            formatted = formatted.rstrip('0').rstrip('.')
        # 빈 문자열이 되면 "0"으로 처리
        if not formatted:
            return 0.0
        return float(formatted)
    return value


class ExchangeResponseHandler:
    """거래소 응답 처리 공통 클래스"""
    
    @staticmethod
    def handle_http_error(response, symbol: str, exchange: str) -> bool:
        """
        HTTP 에러 처리 공통 로직
        
        Args:
            response: HTTP 응답 객체
            symbol: 심볼명
            exchange: 거래소명
            
        Returns:
            에러가 있으면 True, 정상이면 False
        """
        if response.status == 400:
            print(f"⚠️ {symbol} {exchange}: 잘못된 요청 (400) - 심볼이 존재하지 않을 수 있음")
            return True
        elif response.status == 429:
            print(f"⚠️ {symbol} {exchange}: API 제한 초과 (429)")
            return True
        elif response.status != 200:
            print(f"⚠️ {symbol} {exchange}: HTTP {response.status}")
            return True
        return False
    
    @staticmethod
    def handle_timeout_error(symbol: str, exchange: str) -> None:
        """타임아웃 에러 처리"""
        print(f"⏰ {symbol} {exchange}: 타임아웃")
    
    @staticmethod
    def handle_general_error(symbol: str, exchange: str, error: Exception) -> None:
        """일반 에러 처리"""
        print(f"❌ {symbol} {exchange} 오류: {error}")
    
    @staticmethod
    def handle_insufficient_data(symbol: str, exchange: str, data_count: int) -> None:
        """데이터 부족 에러 처리"""
        print(f"⚠️ {symbol} {exchange}: 캔들 데이터 부족 ({data_count}개)")


class CandleDataBuilder:
    """캔들 데이터 구조 생성 공통 클래스"""
    
    @staticmethod
    def create_candle_result(exchange: str, symbol: str, candles: List, 
                           base: str, target: str, data_format: str = "array") -> Dict:
        """
        캔들 결과 데이터 구조 생성 (10개 캔들)
        
        Args:
            exchange: 거래소명
            symbol: 심볼명
            candles: 캔들 데이터 리스트 (최신 10개, 오래된 순서로 입력됨)
            base: 기본 통화
            target: 대상 통화
            data_format: 데이터 형식 ("array" 또는 "object")
            
        Returns:
            표준화된 캔들 결과 딕셔너리 (candle_1 ~ candle_10, candle_1이 최신 데이터)
        """
        
        result = {
            "exchange_id": exchange,
            "base": base,
            "target": target
        }
        
        # 최신 10개만 사용 (이미 호출하는 쪽에서 처리됨)
        candles_to_process = candles[-10:] if len(candles) > 10 else candles
        
        # 역순으로 처리하여 candle_1이 최신 데이터가 되도록 함
        for i, candle in enumerate(reversed(candles_to_process), start=1):
            candle_key = f"candle_{i}"
            
            if data_format == "array":
                # 배열 형식 처리 (거래소별 구조 차이 처리)
                if exchange == "gate":
                    # Gate.io: [timestamp, volume, open, high, low, close, quote_volume, is_closed]
                    result[candle_key] = {
                        "timestamp": int(candle[0]) if isinstance(candle[0], (int, float)) else int(float(candle[0])),
                        "open": format_float_safely(float(candle[2])),
                        "high": format_float_safely(float(candle[3])),
                        "low": format_float_safely(float(candle[4])),
                        "close": format_float_safely(float(candle[5])),
                        "volume": format_float_safely(float(candle[1])),
                    }
                elif exchange == "gdax":
                    # GDAX (Coinbase Pro): [timestamp, low, high, open, close, volume]
                    result[candle_key] = {
                        "timestamp": int(candle[0]) if isinstance(candle[0], (int, float)) else int(float(candle[0])),
                        "open": format_float_safely(float(candle[3])),
                        "high": format_float_safely(float(candle[2])),
                        "low": format_float_safely(float(candle[1])),
                        "close": format_float_safely(float(candle[4])),
                        "volume": format_float_safely(float(candle[5])),
                    }
                else:
                    # 일반 배열 형식: [timestamp, open, high, low, close, volume, ...]
                    result[candle_key] = {
                        "timestamp": int(candle[0]) if isinstance(candle[0], (int, float)) else int(float(candle[0])),
                        "open": format_float_safely(float(candle[1])),
                        "high": format_float_safely(float(candle[2])),
                        "low": format_float_safely(float(candle[3])),
                        "close": format_float_safely(float(candle[4])),
                        "volume": format_float_safely(float(candle[5])),
                    }
            else:
                # 객체 형식: {"open": "value", "high": "value", ...}
                timestamp = candle.get('timestamp') or candle.get('t') or candle.get('time') or candle.get('time_ms')
                if timestamp is None and 'open' in candle:
                    # 타임스탬프가 없으면 None으로 설정 (나중에 처리)
                    timestamp = None
                elif timestamp:
                    timestamp = int(float(timestamp)) if isinstance(timestamp, str) else int(timestamp)
                
                result[candle_key] = {
                    "timestamp": timestamp,
                    "open": format_float_safely(float(candle.get('open', candle.get('o', 0)))),
                    "high": format_float_safely(float(candle.get('high', candle.get('h', 0)))),
                    "low": format_float_safely(float(candle.get('low', candle.get('l', 0)))),
                    "close": format_float_safely(float(candle.get('close', candle.get('c', 0)))),
                    "volume": format_float_safely(float(candle.get('volume', candle.get('v', candle.get('baseVol', 0))))),
                }
        
        # 10개 미만인 경우 빈 필드 채우기
        for i in range(len(candles_to_process) + 1, 11):
            result[f"candle_{i}"] = None
        
        return result
    
    @staticmethod
    def create_gate_candle_result(exchange: str, symbol: str, last_closed: List, current_candle: List, base: str, target: str) -> Dict:
        """
        Gate.io 전용 캔들 결과 생성 (특별한 배열 구조)
        Gate.io: [timestamp, volume, open, high, low, close, quote_volume, is_closed]
        """
        return {
            "exchange_id": exchange,
            "base": base,
            "target": target,
            "last_closed": {
                "open": format_float_safely(float(last_closed[2])),
                "high": format_float_safely(float(last_closed[3])),
                "low": format_float_safely(float(last_closed[4])),
                "close": format_float_safely(float(last_closed[5])),
                "volume": format_float_safely(float(last_closed[1])),
            },
            "current_candle": {
                "open": format_float_safely(float(current_candle[2])),
                "high": format_float_safely(float(current_candle[3])),
                "low": format_float_safely(float(current_candle[4])),
                "close": format_float_safely(float(current_candle[5])),
                "volume": format_float_safely(float(current_candle[1])),
            }
        }
    
    @staticmethod
    def create_gdax_candle_result(exchange: str, symbol: str, last_closed: List, current_candle: List, base: str, target: str) -> Dict:
        """
        GDAX (Coinbase Pro) 전용 캔들 결과 생성 (특별한 배열 구조)
        GDAX: [timestamp, low, high, open, close, volume]
        """
        return {
            "exchange_id": exchange,
            "base": base,
            "target": target,
            "last_closed": {
                "open": format_float_safely(float(last_closed[3])),
                "high": format_float_safely(float(last_closed[2])),
                "low": format_float_safely(float(last_closed[1])),
                "close": format_float_safely(float(last_closed[4])),
                "volume": format_float_safely(float(last_closed[5])),
            },
            "current_candle": {
                "open": format_float_safely(float(current_candle[3])),
                "high": format_float_safely(float(current_candle[2])),
                "low": format_float_safely(float(current_candle[1])),
                "close": format_float_safely(float(current_candle[4])),
                "volume": format_float_safely(float(current_candle[5])),
            }
        }
    
    @staticmethod
    def create_huobi_candle_result(exchange: str, symbol: str, last_closed: Dict, current_candle: Dict, base: str, target: str) -> Dict:
        """
        Huobi 전용 캔들 결과 생성 (amount 필드 사용)
        Huobi: {"id":1760416200,"open":113490.0,"close":113312.14,"amount":123.45,...}
        """
        return {
            "exchange_id": exchange,
            "base": base,
            "target": target,
            "last_closed": {
                "open": format_float_safely(float(last_closed['open'])),
                "high": format_float_safely(float(last_closed['high'])),
                "low": format_float_safely(float(last_closed['low'])),
                "close": format_float_safely(float(last_closed['close'])),
                "volume": format_float_safely(float(last_closed['amount'])),
            },
            "current_candle": {
                "open": format_float_safely(float(current_candle['open'])),
                "high": format_float_safely(float(current_candle['high'])),
                "low": format_float_safely(float(current_candle['low'])),
                "close": format_float_safely(float(current_candle['close'])),
                "volume": format_float_safely(float(current_candle['amount'])),
            }
        }
    
    @staticmethod
    def create_upbit_candle_result(exchange: str, symbol: str, last_closed: Dict, current_candle: Dict, base: str, target: str) -> Dict:
        """
        Upbit 전용 캔들 결과 생성 (특별한 필드명 사용)
        Upbit: {"opening_price":169800000.0,"high_price":169950000.0,"trade_price":169900000.0,...}
        """
        return {
            "exchange_id": exchange,
            "base": base,
            "target": target,
            "last_closed": {
                "open": format_float_safely(float(last_closed['opening_price'])),
                "high": format_float_safely(float(last_closed['high_price'])),
                "low": format_float_safely(float(last_closed['low_price'])),
                "close": format_float_safely(float(last_closed['trade_price'])),
                "volume": format_float_safely(float(last_closed['candle_acc_trade_volume'])),
            },
            "current_candle": {
                "open": format_float_safely(float(current_candle['opening_price'])),
                "high": format_float_safely(float(current_candle['high_price'])),
                "low": format_float_safely(float(current_candle['low_price'])),
                "close": format_float_safely(float(current_candle['trade_price'])),
                "volume": format_float_safely(float(current_candle['candle_acc_trade_volume'])),
            }
        }
    
    @staticmethod
    def create_kraken_candle_result(exchange: str, symbol: str, last_closed: List, current_candle: List, base: str, target: str) -> Dict:
        """
        Kraken 전용 캔들 결과 생성 (특별한 배열 구조)
        Kraken: [timestamp, open, high, low, close, vwap, volume, count]
        """
        return {
            "exchange_id": exchange,
            "base": base,
            "target": target,
            "last_closed": {
                "open": format_float_safely(float(last_closed[1])),
                "high": format_float_safely(float(last_closed[2])),
                "low": format_float_safely(float(last_closed[3])),
                "close": format_float_safely(float(last_closed[4])),
                "volume": format_float_safely(float(last_closed[6])),  # volume은 인덱스 6
            },
            "current_candle": {
                "open": format_float_safely(float(current_candle[1])),
                "high": format_float_safely(float(current_candle[2])),
                "low": format_float_safely(float(current_candle[3])),
                "close": format_float_safely(float(current_candle[4])),
                "volume": format_float_safely(float(current_candle[6])),  # volume은 인덱스 6
            }
        }
    
    @staticmethod
    def create_bitstamp_candle_result(exchange: str, symbol: str, last_closed: Dict, current_candle: Dict, base: str, target: str) -> Dict:
        """
        Bitstamp 전용 캔들 결과 생성 (객체 형식)
        Bitstamp: {"timestamp": "1760430900", "open": "112063", "high": "112178", "low": "112057", "close": "112161", "volume": "3.59308520"}
        """
        return {
            "exchange_id": exchange,
            "base": base,
            "target": target,
            "last_closed": {
                "open": format_float_safely(float(last_closed['open'])),
                "high": format_float_safely(float(last_closed['high'])),
                "low": format_float_safely(float(last_closed['low'])),
                "close": format_float_safely(float(last_closed['close'])),
                "volume": format_float_safely(float(last_closed['volume'])),
            },
            "current_candle": {
                "open": format_float_safely(float(current_candle['open'])),
                "high": format_float_safely(float(current_candle['high'])),
                "low": format_float_safely(float(current_candle['low'])),
                "close": format_float_safely(float(current_candle['close'])),
                "volume": format_float_safely(float(current_candle['volume'])),
            }
        }
    
    @staticmethod
    def create_crypto_com_candle_result(exchange: str, symbol: str, last_closed: Dict, current_candle: Dict, base: str, target: str) -> Dict:
        """
        Crypto.com 전용 캔들 결과 생성 (객체 형식)
        Crypto.com: {"o":"115258.38","h":"115258.38","l":"115071.20","c":"115147.25","v":"26.08208","t":1760402400000}
        """
        return {
            "exchange_id": exchange,
            "base": base,
            "target": target,
            "last_closed": {
                "open": format_float_safely(float(last_closed['o'])),
                "high": format_float_safely(float(last_closed['h'])),
                "low": format_float_safely(float(last_closed['l'])),
                "close": format_float_safely(float(last_closed['c'])),
                "volume": format_float_safely(float(last_closed['v'])),
            },
            "current_candle": {
                "open": format_float_safely(float(current_candle['o'])),
                "high": format_float_safely(float(current_candle['h'])),
                "low": format_float_safely(float(current_candle['l'])),
                "close": format_float_safely(float(current_candle['c'])),
                "volume": format_float_safely(float(current_candle['v'])),
            }
        }


class ExchangeAPIClient:
    """거래소 API 호출 공통 클라이언트"""
    
    def __init__(self, exchange: str, max_concurrent: int):
        self.exchange = exchange
        self.max_concurrent = max_concurrent
        self.semaphore = asyncio.Semaphore(max_concurrent)
    
    async def fetch_with_semaphore(self, session: aiohttp.ClientSession, symbol: str, 
                                 fetch_func: Callable, request_delay: float = 0.6) -> Optional[Dict]:
        """
        세마포어를 사용한 비동기 요청
        
        Args:
            session: aiohttp 세션
            symbol: 심볼명
            fetch_func: 실제 API 호출 함수
            request_delay: 요청 간 지연 시간
            
        Returns:
            API 응답 결과 또는 None
        """
        async with self.semaphore:
            await asyncio.sleep(request_delay)
            return await fetch_func(session, symbol)
    
    async def process_symbols(self, symbols: List[str], fetch_func: Callable) -> List[Dict]:
        """
        심볼 리스트를 비동기로 처리
        
        Args:
            symbols: 심볼 리스트
            fetch_func: 람다 함수 (session, symbol) -> fetch_with_semaphore 호출
            
        Returns:
            성공한 결과 리스트
        """
        async with aiohttp.ClientSession() as session:
            tasks = [fetch_func(session, symbol) for symbol in symbols]
            results = await asyncio.gather(*tasks, return_exceptions=True)
        
        return [r for r in results if r is not None and not isinstance(r, Exception)]


class ExchangeDataValidator:
    """거래소 데이터 검증 공통 클래스"""
    
    @staticmethod
    def validate_candle_data(candles: List, symbol: str, exchange: str, min_count: int = 2) -> bool:
        """
        캔들 데이터 유효성 검증
        
        Args:
            candles: 캔들 데이터 리스트
            symbol: 심볼명
            exchange: 거래소명
            min_count: 최소 필요한 캔들 개수
            
        Returns:
            유효하면 True, 아니면 False
        """
        if not candles:
            print(f"⚠️ {symbol} {exchange}: 데이터 없음")
            return False
        
        if len(candles) < min_count:
            ExchangeResponseHandler.handle_insufficient_data(symbol, exchange, len(candles))
            return False
        
        return True
    
    @staticmethod
    def validate_api_response(data: Dict, symbol: str, exchange: str, 
                            success_conditions: Dict[str, Any]) -> bool:
        """
        API 응답 유효성 검증
        
        Args:
            data: API 응답 데이터
            symbol: 심볼명
            exchange: 거래소명
            success_conditions: 성공 조건 딕셔너리
            
        Returns:
            유효하면 True, 아니면 False
        """
        for key, expected_value in success_conditions.items():
            if data.get(key) != expected_value:
                print(f"⚠️ {symbol} {exchange}: API 에러 - {key}={data.get(key)} (예상: {expected_value})")
                return False
        return True


# 공통 에러 처리 데코레이터
def handle_exchange_errors(symbol: str, exchange: str):
    """거래소 API 호출 에러 처리 데코레이터"""
    def decorator(func):
        async def wrapper(*args, **kwargs):
            try:
                return await func(*args, **kwargs)
            except asyncio.TimeoutError:
                ExchangeResponseHandler.handle_timeout_error(symbol, exchange)
                return None
            except Exception as e:
                ExchangeResponseHandler.handle_general_error(symbol, exchange, e)
                return None
        return wrapper
    return decorator


if __name__ == "__main__":
    print("🔧 ExchangeUtils 모듈이 로드되었습니다.")
    print("사용법: from exchange_utils import ExchangeAPIClient, CandleDataBuilder")
