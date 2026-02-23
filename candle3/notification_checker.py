"""
알림 체크 모듈
- Redis에서 알림 구독 정보를 조회하고 캔들 데이터와 비교
- 조건 만족 시 푸시 알림 전송
- 보편적인 방식: SCAN 사용, 병렬 처리, 이벤트 기반 체크
"""

import json
import time
import redis
from typing import Dict, List, Optional, Set
from datetime import datetime
from firebase_admin import firestore, messaging
from concurrent.futures import ThreadPoolExecutor, as_completed


class NotificationChecker:
    """알림 체크 및 전송 클래스"""
    
    def __init__(self, redis_client: redis.Redis, firestore_db: Optional[firestore.Client] = None, max_workers: int = 10):
        self.redis_client = redis_client
        self.firestore_db = firestore_db
        self.max_workers = max_workers  # 병렬 처리 워커 수
        # 이미 알림을 보낸 구독 정보 추적 (중복 방지)
        # 키: "notification_sent:{userId}:{exchangeId}:{base}:{target}:{candle_timestamp}"
        self.sent_notifications: Set[str] = set()
    
    def _scan_notification_keys(self) -> List[str]:
        """
        Redis SCAN 명령어를 사용하여 알림 구독 키 조회 (비블로킹)
        
        Returns:
            알림 구독 키 리스트
        """
        notification_keys = []
        cursor = 0
        
        while True:
            try:
                # SCAN 명령어로 키 조회 (비블로킹, 배치 처리)
                cursor, keys = self.redis_client.scan(
                    cursor=cursor,
                    match="notification:*",
                    count=100  # 한 번에 최대 100개씩 조회
                )
                
                # 키를 문자열로 변환
                for key in keys:
                    if isinstance(key, bytes):
                        notification_keys.append(key.decode('utf-8'))
                    else:
                        notification_keys.append(key)
                
                # 커서가 0이면 모든 키를 조회한 것
                if cursor == 0:
                    break
                    
            except Exception as e:
                print(f"❌ SCAN 중 오류: {e}")
                break
        
        return notification_keys
    
    def _process_single_notification(self, key: str) -> Dict[str, int]:
        """
        단일 알림 구독 처리 (병렬 처리용)
        
        Args:
            key: 알림 구독 Redis 키
            
        Returns:
            처리 결과 {"checked": 1, "sent": 0 or 1, "errors": 0 or 1}
        """
        result = {"checked": 0, "sent": 0, "errors": 0}
        
        try:
            result["checked"] = 1
            
            # 알림 구독 정보 조회
            subscription_data_str = self.redis_client.get(key)
            if not subscription_data_str:
                return result
            
            subscription_data = json.loads(subscription_data_str)
            
            # 비활성화된 구독은 스킵
            if not subscription_data.get("isActive", True):
                return result
            
            userId = subscription_data.get("userId")
            exchangeId = subscription_data.get("exchangeId")
            base = subscription_data.get("base")
            target = subscription_data.get("target")
            thresholdPrice = subscription_data.get("thresholdPrice")
            subscriptionTimestamp = subscription_data.get("timestamp")
            
            if not all([userId, exchangeId, base, target, thresholdPrice, subscriptionTimestamp]):
                print(f"⚠️ 알림 구독 정보 불완전: {key}")
                return result
            
            subscription_key = key
            
            # TTL 만료 알림 체크 (3일, 1일 남았을 때)
            self._check_and_send_ttl_expiry_notification(
                userId=userId,
                exchangeId=exchangeId,
                base=base,
                target=target,
                subscription_key=subscription_key,
                subscription_data=subscription_data
            )
            
            # 캔들 데이터 조회
            candle_key = f"{exchangeId}:{base}:{target}"
            candle_data_str = self.redis_client.get(candle_key)
            
            if not candle_data_str:
                # 캔들 데이터가 없으면 스킵
                return result
            
            candle_data = json.loads(candle_data_str)
            
            # 알림 체크 및 전송 (구독 정보도 전달하여 업데이트 가능하도록)
            sent = self._check_and_send_notification(
                userId=userId,
                exchangeId=exchangeId,
                base=base,
                target=target,
                thresholdPrice=thresholdPrice,
                subscriptionTimestamp=subscriptionTimestamp,
                candle_data=candle_data,
                subscription_key=subscription_key,
                subscription_data=subscription_data
            )
            
            if sent:
                result["sent"] = 1
        
        except Exception as e:
            result["errors"] = 1
            print(f"❌ 알림 체크 중 오류 ({key}): {e}")
        
        return result
    
    def check_notifications(self) -> Dict[str, int]:
        """
        모든 알림 구독 정보를 체크하고 조건 만족 시 알림 전송 (병렬 처리)
        
        Returns:
            체크 결과 통계 {"checked": 개수, "sent": 개수, "errors": 개수}
        """
        if self.redis_client is None:
            print("❌ Redis 클라이언트가 연결되지 않았습니다.")
            return {"checked": 0, "sent": 0, "errors": 0}
        
        stats = {"checked": 0, "sent": 0, "errors": 0}
        
        try:
            # Redis SCAN을 사용하여 알림 구독 키 조회 (비블로킹)
            notification_keys = self._scan_notification_keys()
            
            if not notification_keys:
                print("📭 알림 구독 정보가 없습니다.")
                return stats
            
            print(f"🔔 알림 체크 시작: {len(notification_keys)}개 구독 (병렬 처리: {self.max_workers} 워커)")
            
            # 병렬 처리로 모든 구독 체크
            with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
                # 모든 구독에 대해 병렬 처리 시작
                future_to_key = {
                    executor.submit(self._process_single_notification, key): key
                    for key in notification_keys
                }
                
                # 결과 수집
                for future in as_completed(future_to_key):
                    try:
                        result = future.result()
                        stats["checked"] += result.get("checked", 0)
                        stats["sent"] += result.get("sent", 0)
                        stats["errors"] += result.get("errors", 0)
                    except Exception as e:
                        stats["errors"] += 1
                        key = future_to_key[future]
                        print(f"❌ 병렬 처리 중 오류 ({key}): {e}")
            
            print(f"✅ 알림 체크 완료: 확인 {stats['checked']}개, 전송 {stats['sent']}개, 오류 {stats['errors']}개")
            return stats
        
        except Exception as e:
            print(f"❌ 알림 체크 중 전체 오류: {e}")
            return stats
    
    def _process_notification_batch(self, keys: List[str]) -> Dict[str, int]:
        """
        배치 단위로 알림 구독 처리 (병렬 처리 가능)
        
        Args:
            keys: 처리할 알림 구독 키 리스트
            
        Returns:
            배치 처리 결과 {"checked": 개수, "sent": 개수, "errors": 개수}
        """
        batch_stats = {"checked": 0, "sent": 0, "errors": 0}
        
        for key in keys:
            try:
                batch_stats["checked"] += 1
                
                # 알림 구독 정보 조회
                subscription_data_str = self.redis_client.get(key)
                if not subscription_data_str:
                    continue
                
                subscription_data = json.loads(subscription_data_str)
                
                # 비활성화된 구독은 스킵
                if not subscription_data.get("isActive", True):
                    continue
                
                userId = subscription_data.get("userId")
                exchangeId = subscription_data.get("exchangeId")
                base = subscription_data.get("base")
                target = subscription_data.get("target")
                thresholdPrice = subscription_data.get("thresholdPrice")
                subscriptionTimestamp = subscription_data.get("timestamp")
                
                if not all([userId, exchangeId, base, target, thresholdPrice, subscriptionTimestamp]):
                    print(f"⚠️ 알림 구독 정보 불완전: {key}")
                    continue
                
                subscription_key = key if isinstance(key, str) else key.decode('utf-8')
                
                # TTL 만료 알림 체크 (3일, 1일 남았을 때)
                self._check_and_send_ttl_expiry_notification(
                    userId=userId,
                    exchangeId=exchangeId,
                    base=base,
                    target=target,
                    subscription_key=subscription_key,
                    subscription_data=subscription_data
                )
                
                # 캔들 데이터 조회
                candle_key = f"{exchangeId}:{base}:{target}"
                candle_data_str = self.redis_client.get(candle_key)
                
                if not candle_data_str:
                    # 캔들 데이터가 없으면 스킵
                    continue
                
                candle_data = json.loads(candle_data_str)
                
                # 알림 체크 및 전송 (구독 정보도 전달하여 업데이트 가능하도록)
                sent = self._check_and_send_notification(
                    userId=userId,
                    exchangeId=exchangeId,
                    base=base,
                    target=target,
                    thresholdPrice=thresholdPrice,
                    subscriptionTimestamp=subscriptionTimestamp,
                    candle_data=candle_data,
                    subscription_key=subscription_key,
                    subscription_data=subscription_data
                )
                
                if sent:
                    batch_stats["sent"] += 1
            
            except Exception as e:
                batch_stats["errors"] += 1
                print(f"❌ 알림 체크 중 오류 ({key}): {e}")
                continue
        
        return batch_stats
    
    def _check_and_send_notification(
        self,
        userId: str,
        exchangeId: str,
        base: str,
        target: str,
        thresholdPrice: float,
        subscriptionTimestamp: float,
        candle_data: Dict,
        subscription_key: str,
        subscription_data: Dict
    ) -> bool:
        """
        개별 알림 구독에 대해 캔들 데이터를 체크하고 조건 만족 시 알림 전송
        마지막 체크 타임스탬프부터 체크하여 업데이트된 캔들 데이터의 값 변동도 반영
        
        Args:
            userId: 사용자 ID
            exchangeId: 거래소 ID
            base: 기준 통화
            target: 대상 통화
            thresholdPrice: 목표 가격
            subscriptionTimestamp: 알림 구독 타임스탬프 (Unix timestamp)
            candle_data: 캔들 데이터 (candle_1 ~ candle_10)
            subscription_key: 구독 정보 Redis 키
            subscription_data: 구독 정보 딕셔너리 (업데이트용)
            
        Returns:
            알림 전송 여부 (True: 전송됨, False: 전송 안됨)
        """
        try:
            # 마지막 체크 타임스탬프 조회 (없으면 구독 타임스탬프 사용)
            lastCheckedTimestamp = subscription_data.get("lastCheckedTimestamp")
            if lastCheckedTimestamp is None:
                lastCheckedTimestamp = subscriptionTimestamp
            else:
                # 타임스탬프 형식 확인 (밀리초 또는 초)
                if lastCheckedTimestamp > 1e12:
                    lastCheckedTimestamp = lastCheckedTimestamp / 1000
            
            # 타임스탬프를 초 단위로 정규화하는 헬퍼 함수
            def normalize_timestamp(ts):
                if ts > 1e12:
                    return ts / 1000
                return ts
            
            # 체크할 캔들들을 수집 (마지막 체크 타임스탬프부터)
            candles_to_check = []
            max_timestamp = lastCheckedTimestamp
            
            for i in range(1, 11):
                candle_key = f"candle_{i}"
                candle = candle_data.get(candle_key)
                
                if candle is None:
                    continue
                
                candle_timestamp = candle.get("timestamp")
                if candle_timestamp is None:
                    continue
                
                candle_timestamp_seconds = normalize_timestamp(candle_timestamp)
                
                # 구독 타임스탬프 이후의 캔들만 체크
                if candle_timestamp_seconds < subscriptionTimestamp:
                    continue
                
                # 마지막 체크 타임스탬프부터 체크 (이후가 아니라부터)
                if candle_timestamp_seconds >= lastCheckedTimestamp:
                    candles_to_check.append({
                        'candle': candle,
                        'timestamp': candle_timestamp,
                        'timestamp_seconds': candle_timestamp_seconds
                    })
                    max_timestamp = max(max_timestamp, candle_timestamp_seconds)
            
            # 체크할 캔들이 없으면 종료
            if not candles_to_check:
                return False
            
            # 모든 체크 대상 캔들에 대해 알림 체크 및 전송
            sent_count = 0
            symbol = f"{base}/{target}"
            
            for candle_info in candles_to_check:
                candle = candle_info['candle']
                candle_timestamp = candle_info['timestamp']
                candle_timestamp_seconds = candle_info['timestamp_seconds']
                
                # 가격 체크: low <= thresholdPrice <= high
                low = float(candle.get("low", 0))
                high = float(candle.get("high", 0))
                close = float(candle.get("close", 0))
                
                # 범위 체크
                if low <= thresholdPrice <= high:
                    # 중복 알림 방지: 이미 이 캔들에 대해 알림을 보냈는지 확인
                    notification_id = f"{userId}:{exchangeId}:{base}:{target}:{candle_timestamp}"
                    
                    if notification_id in self.sent_notifications:
                        # 이미 전송한 알림은 스킵
                        continue
                    
                    # 알림 전송
                    success = self._send_push_notification(
                        userId=userId,
                        thresholdPrice=thresholdPrice,
                        exchangeId=exchangeId,
                        base=base,
                        target=target
                    )
                    
                    if success:
                        # 전송 성공 시 추적 목록에 추가 (중복 방지)
                        self.sent_notifications.add(notification_id)
                        sent_count += 1
                        print(f"✅ 알림 전송 성공: {symbol} - 목표가 {thresholdPrice}, 종가 {close} (캔들 타임스탬프: {candle_timestamp_seconds})")
                    else:
                        print(f"⚠️ 알림 전송 실패: {symbol} (캔들 타임스탬프: {candle_timestamp_seconds})")
            
            # 마지막 체크 타임스탬프 업데이트 (체크한 캔들 중 최대 타임스탬프로)
            if max_timestamp > lastCheckedTimestamp:
                subscription_data["lastCheckedTimestamp"] = max_timestamp
                # Redis에 업데이트된 구독 정보 저장
                try:
                    updated_data_str = json.dumps(subscription_data, ensure_ascii=False)
                    self.redis_client.set(subscription_key, updated_data_str)
                except Exception as e:
                    print(f"⚠️ 구독 정보 업데이트 실패 ({subscription_key}): {e}")
            
            return sent_count > 0
        
        except Exception as e:
            print(f"❌ 알림 체크 중 오류 ({subscription_key}): {e}")
            return False
    
    def _get_fcm_token(self, userId: str) -> Optional[str]:
        """
        Firestore에서 사용자의 FCM 토큰 조회
        
        Args:
            userId: 사용자 ID
            
        Returns:
            FCM 토큰 (없으면 None)
        """
        try:
            if self.firestore_db is None:
                print(f"⚠️ Firestore가 초기화되지 않아 FCM 토큰을 조회할 수 없습니다: {userId}")
                return None
            
            user_ref = self.firestore_db.collection('users').document(userId)
            user_doc = user_ref.get()
            
            if not user_doc.exists:
                print(f"⚠️ 사용자 문서가 없습니다: {userId}")
                return None
            
            user_data = user_doc.to_dict()
            fcm_token = user_data.get('fcmToken') if user_data else None
            
            if not fcm_token:
                print(f"⚠️ FCM 토큰이 없습니다: {userId}")
                return None
            
            return fcm_token
        
        except Exception as e:
            print(f"❌ FCM 토큰 조회 중 오류 ({userId}): {e}")
            return None
    
    def _send_push_notification(
        self,
        userId: str,
        thresholdPrice: float,
        exchangeId: str,
        base: str,
        target: str
    ) -> bool:
        """
        푸시 알림 전송 (Firebase Cloud Messaging)
        
        Args:
            userId: 사용자 ID
            thresholdPrice: 설정 가격
            exchangeId: 거래소 ID
            base: 기준 통화
            target: 대상 통화
            
        Returns:
            전송 성공 여부
        """
        try:
            # Firestore에서 FCM 토큰 조회
            fcm_token = self._get_fcm_token(userId)
            
            if not fcm_token:
                print(f"⚠️ FCM 토큰이 없어 알림을 전송할 수 없습니다: {userId}")
                return False
            
            # 앱에서 다국어 처리하므로 영어 기본 메시지만 전송
            message_data = self._get_price_alert_message(exchangeId, base, target, thresholdPrice)
            
            # FCM 메시지 생성
            message = messaging.Message(
                notification=messaging.Notification(
                    title=message_data['title'],
                    body=message_data['body']
                ),
                data={
                    'type': 'price_alert',
                    'exchangeId': exchangeId,
                    'base': base,
                    'target': target,
                    'thresholdPrice': str(thresholdPrice),
                },
                token=fcm_token,
                # 알림 우선순위 설정 (높음으로 설정하여 즉시 전송)
                android=messaging.AndroidConfig(
                    priority='high',
                    notification=messaging.AndroidNotification(
                        sound='default',
                        channel_id='price_alerts',  # Android 알림 채널 ID
                    )
                ),
                # iOS 알림 설정
                apns=messaging.APNSConfig(
                    payload=messaging.APNSPayload(
                        aps=messaging.Aps(
                            sound='default',
                            badge=1,
                        )
                    )
                )
            )
            
            # FCM으로 알림 전송
            response = messaging.send(message)
            print(f"✅ FCM 알림 전송 성공: {userId} - Message ID: {response}")
            return True
        
        except messaging.UnregisteredError:
            # 토큰이 만료되었거나 유효하지 않음
            print(f"⚠️ FCM 토큰이 유효하지 않습니다 (만료 또는 삭제됨): {userId}")
            # Firestore에서 토큰 삭제 (선택사항)
            try:
                if self.firestore_db:
                    self.firestore_db.collection('users').document(userId).update({'fcmToken': None})
            except Exception as e:
                print(f"⚠️ FCM 토큰 삭제 실패: {e}")
            return False
        
        except messaging.SenderIdMismatchError:
            print(f"❌ FCM Sender ID 불일치: {userId}")
            return False
        
        except messaging.InvalidArgumentError as e:
            print(f"❌ FCM 잘못된 인자: {userId} - {e}")
            return False
        
        except Exception as e:
            print(f"❌ 푸시 알림 전송 중 오류 ({userId}): {e}")
            return False
    
    def _check_and_send_ttl_expiry_notification(
        self,
        userId: str,
        exchangeId: str,
        base: str,
        target: str,
        subscription_key: str,
        subscription_data: Dict
    ) -> bool:
        """
        TTL 만료 알림 체크 및 전송 (3일, 1일 남았을 때)
        
        Args:
            userId: 사용자 ID
            exchangeId: 거래소 ID
            base: 기준 통화
            target: 대상 통화
            subscription_key: 구독 정보 Redis 키
            subscription_data: 구독 정보 딕셔너리 (업데이트용)
            
        Returns:
            알림 전송 여부 (True: 전송됨, False: 전송 안됨)
        """
        try:
            # Redis TTL 확인 (남은 초)
            ttl_seconds = self.redis_client.ttl(subscription_key)
            
            # TTL이 없거나 영구 저장인 경우 스킵
            if ttl_seconds < 0:
                return False
            
            # 3일 = 259200초, 1일 = 86400초
            three_days = 3 * 24 * 60 * 60  # 259200
            one_day = 24 * 60 * 60  # 86400
            
            # 이미 보낸 알림 체크
            ttl_warning_sent = subscription_data.get("ttlWarningSent", {})
            
            # 3일 남았을 때 체크
            if three_days - 3600 <= ttl_seconds <= three_days + 3600:  # ±1시간 허용
                if ttl_warning_sent.get("3days") is None:
                    # 3일 남았을 때 알림 전송
                    days_remaining = 3
                    success = self._send_ttl_expiry_notification(
                        userId=userId,
                        exchangeId=exchangeId,
                        base=base,
                        target=target,
                        days_remaining=days_remaining,
                        subscription_key=subscription_key,
                        subscription_data=subscription_data
                    )
                    if success:
                        # 전송 기록 업데이트
                        if "ttlWarningSent" not in subscription_data:
                            subscription_data["ttlWarningSent"] = {}
                        subscription_data["ttlWarningSent"]["3days"] = time.time()
                        # Redis에 업데이트된 구독 정보 저장
                        try:
                            updated_data_str = json.dumps(subscription_data, ensure_ascii=False)
                            self.redis_client.set(subscription_key, updated_data_str)
                            # TTL도 다시 설정 (업데이트 시 TTL이 리셋되지 않도록)
                            if ttl_seconds > 0:
                                self.redis_client.expire(subscription_key, ttl_seconds)
                        except Exception as e:
                            print(f"⚠️ 구독 정보 업데이트 실패 ({subscription_key}): {e}")
                        return True
            
            # 1일 남았을 때 체크
            if one_day - 3600 <= ttl_seconds <= one_day + 3600:  # ±1시간 허용
                if ttl_warning_sent.get("1day") is None:
                    # 1일 남았을 때 알림 전송
                    days_remaining = 1
                    success = self._send_ttl_expiry_notification(
                        userId=userId,
                        exchangeId=exchangeId,
                        base=base,
                        target=target,
                        days_remaining=days_remaining,
                        subscription_key=subscription_key,
                        subscription_data=subscription_data
                    )
                    if success:
                        # 전송 기록 업데이트
                        if "ttlWarningSent" not in subscription_data:
                            subscription_data["ttlWarningSent"] = {}
                        subscription_data["ttlWarningSent"]["1day"] = time.time()
                        # Redis에 업데이트된 구독 정보 저장
                        try:
                            updated_data_str = json.dumps(subscription_data, ensure_ascii=False)
                            self.redis_client.set(subscription_key, updated_data_str)
                            # TTL도 다시 설정 (업데이트 시 TTL이 리셋되지 않도록)
                            if ttl_seconds > 0:
                                self.redis_client.expire(subscription_key, ttl_seconds)
                        except Exception as e:
                            print(f"⚠️ 구독 정보 업데이트 실패 ({subscription_key}): {e}")
                        return True
            
            return False
        
        except Exception as e:
            print(f"❌ TTL 만료 알림 체크 중 오류 ({subscription_key}): {e}")
            return False
    
    def _get_user_language(self, userId: str) -> str:
        """
        Firestore에서 사용자 언어 설정 조회 (기본값: 'ko')
        
        Args:
            userId: 사용자 ID
            
        Returns:
            언어 코드 ('ko', 'en', 'ja', 'zh')
        """
        try:
            if self.firestore_db is None:
                return 'ko'  # 기본값
            
            user_ref = self.firestore_db.collection('users').document(userId)
            user_doc = user_ref.get()
            
            if not user_doc.exists:
                return 'ko'  # 기본값
            
            user_data = user_doc.to_dict()
            language = user_data.get('language') if user_data else None
            
            # 지원하는 언어 코드만 반환
            supported_languages = ['ko', 'en', 'ja', 'zh']
            if language and language in supported_languages:
                return language
            
            return 'ko'  # 기본값
        
        except Exception as e:
            print(f"⚠️ 사용자 언어 설정 조회 중 오류 ({userId}): {e}")
            return 'ko'  # 기본값
    
    def _get_ttl_expiry_message(self, language: str, symbol: str, days_remaining: int) -> Dict[str, str]:
        """
        TTL 만료 알림 메시지 생성 (다국어 지원)
        
        Args:
            language: 언어 코드 ('ko', 'en', 'ja', 'zh')
            symbol: 심볼 (예: "BTC/USDT")
            days_remaining: 남은 일수 (3 또는 1)
            
        Returns:
            {"title": 제목, "body": 본문, "extend": 연장 버튼 텍스트, "dismiss": 거부 버튼 텍스트}
        """
        messages = {
            'ko': {
                3: {
                    'title': f'{symbol} 알림 구독 만료 예정',
                    'body': f'{symbol} 가격 알림 구독이 3일 후 만료됩니다. 연장하시겠습니까?',
                    'extend': '연장',
                    'dismiss': '나중에'
                },
                1: {
                    'title': f'{symbol} 알림 구독 만료 임박',
                    'body': f'{symbol} 가격 알림 구독이 1일 후 만료됩니다. 연장하시겠습니까?',
                    'extend': '연장',
                    'dismiss': '나중에'
                }
            },
            'en': {
                3: {
                    'title': f'{symbol} Notification Expiring Soon',
                    'body': f'Your {symbol} price alert subscription will expire in 3 days. Would you like to extend it?',
                    'extend': 'Extend',
                    'dismiss': 'Later'
                },
                1: {
                    'title': f'{symbol} Notification Expiring Soon',
                    'body': f'Your {symbol} price alert subscription will expire in 1 day. Would you like to extend it?',
                    'extend': 'Extend',
                    'dismiss': 'Later'
                }
            },
            'ja': {
                3: {
                    'title': f'{symbol} 通知購読の有効期限が近づいています',
                    'body': f'{symbol} 価格アラート購読が3日後に期限切れになります。延長しますか？',
                    'extend': '延長',
                    'dismiss': '後で'
                },
                1: {
                    'title': f'{symbol} 通知購読の有効期限が近づいています',
                    'body': f'{symbol} 価格アラート購読が1日後に期限切れになります。延長しますか？',
                    'extend': '延長',
                    'dismiss': '後で'
                }
            },
            'zh': {
                3: {
                    'title': f'{symbol} 通知订阅即将到期',
                    'body': f'您的 {symbol} 价格提醒订阅将在3天后到期。是否要延长？',
                    'extend': '延长',
                    'dismiss': '稍后'
                },
                1: {
                    'title': f'{symbol} 通知订阅即将到期',
                    'body': f'您的 {symbol} 价格提醒订阅将在1天后到期。是否要延长？',
                    'extend': '延长',
                    'dismiss': '稍后'
                }
            }
        }
        
        # 기본값: 한국어
        return messages.get(language, messages['ko']).get(days_remaining, messages['ko'][3])
    
    def _get_price_alert_message(self, exchangeId: str, base: str, target: str, thresholdPrice: float) -> Dict[str, str]:
        """
        가격 도달 알림 메시지 생성 (앱에서 다국어 처리하므로 영어 기본 메시지만 전송)
        
        Args:
            exchangeId: 거래소 ID
            base: 기준 통화
            target: 대상 통화
            thresholdPrice: 설정 가격
            
        Returns:
            {"title": 제목, "body": 본문} (영어 기본 메시지)
        """
        symbol = f"{base}/{target}"
        
        # 거래소 이름 (영어 기본)
        exchange_name = exchangeId.upper() if exchangeId else 'Exchange'
        
        # 앱에서 다국어 처리하므로 영어 기본 메시지만 전송
        return {
            'title': f'{exchange_name} {symbol} Price Alert',
            'body': f'Target price {thresholdPrice} has been reached.\n\nTrade page link for this coin'
        }
    
    def _send_ttl_expiry_notification(
        self,
        userId: str,
        exchangeId: str,
        base: str,
        target: str,
        days_remaining: int,
        subscription_key: str,
        subscription_data: Dict
    ) -> bool:
        """
        TTL 만료 알림 전송 (Firebase Cloud Messaging)
        
        Args:
            userId: 사용자 ID
            exchangeId: 거래소 ID
            base: 기준 통화
            target: 대상 통화
            days_remaining: 남은 일수 (3 또는 1)
            subscription_key: 구독 정보 Redis 키
            subscription_data: 구독 정보 딕셔너리
            
        Returns:
            전송 성공 여부
        """
        try:
            # Firestore에서 FCM 토큰 조회
            fcm_token = self._get_fcm_token(userId)
            
            if not fcm_token:
                print(f"⚠️ FCM 토큰이 없어 TTL 만료 알림을 전송할 수 없습니다: {userId}")
                return False
            
            # 사용자 언어 설정 조회
            language = self._get_user_language(userId)
            
            # 다국어 메시지 생성
            symbol = f"{base}/{target}"
            message_data = self._get_ttl_expiry_message(language, symbol, days_remaining)
            
            # FCM 메시지 생성 (액션 정보는 data 필드에 포함, 앱에서 처리)
            message = messaging.Message(
                notification=messaging.Notification(
                    title=message_data['title'],
                    body=message_data['body']
                ),
                data={
                    'type': 'ttl_expiry',
                    'action': 'extend_or_dismiss',
                    'subscription_key': subscription_key,
                    'exchangeId': exchangeId,
                    'base': base,
                    'target': target,
                    'days_remaining': str(days_remaining),
                    'language': language,
                    'extend_action': 'extend',
                    'dismiss_action': 'dismiss',
                    'extend_button_text': message_data['extend'],
                    'dismiss_button_text': message_data['dismiss']
                },
                token=fcm_token,
                # Android 알림 설정
                android=messaging.AndroidConfig(
                    priority='high',
                    notification=messaging.AndroidNotification(
                        sound='default',
                        channel_id='price_alerts',
                        click_action='FLUTTER_NOTIFICATION_CLICK'
                    )
                ),
                # iOS 알림 설정
                apns=messaging.APNSConfig(
                    payload=messaging.APNSPayload(
                        aps=messaging.Aps(
                            sound='default',
                            badge=1,
                            category='TTL_EXPIRY_CATEGORY'  # iOS 카테고리 (액션 버튼용)
                        )
                    )
                )
            )
            
            # FCM으로 알림 전송
            response = messaging.send(message)
            print(f"✅ TTL 만료 알림 전송 성공: {userId} - {symbol} ({days_remaining}일 남음) - Message ID: {response}")
            return True
        
        except messaging.UnregisteredError:
            print(f"⚠️ FCM 토큰이 유효하지 않습니다 (만료 또는 삭제됨): {userId}")
            return False
        
        except messaging.SenderIdMismatchError:
            print(f"❌ FCM Sender ID 불일치: {userId}")
            return False
        
        except messaging.InvalidArgumentError as e:
            print(f"❌ FCM 잘못된 인자: {userId} - {e}")
            return False
        
        except Exception as e:
            print(f"❌ TTL 만료 알림 전송 중 오류 ({userId}): {e}")
            return False
    
    def clear_sent_notifications(self, max_age_seconds: int = 3600):
        """
        오래된 전송 기록 정리 (메모리 절약)
        
        Args:
            max_age_seconds: 최대 보관 시간 (초), 기본값 1시간
        """
        # 현재는 간단한 구현이므로 전체 정리
        # 실제로는 타임스탬프 기반으로 오래된 항목만 제거해야 함
        if len(self.sent_notifications) > 10000:
            # 너무 많아지면 전체 정리
            self.sent_notifications.clear()
            print("🧹 전송 기록 정리 완료")

