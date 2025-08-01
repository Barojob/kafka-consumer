package barojob.kafka_consumer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

@Slf4j
@Service
@RequiredArgsConstructor
public class NotificationService {

    private final RedisTemplate<String, String> redisTemplate;

    public void processNotification(String topic, String snowflakeId, Object message) {
        log.info("[{}] 토픽 메시지 수신 시도: {}", topic, snowflakeId);

        if (snowflakeId.startsWith("error")) {
            log.error("DLQ 에러 테스트용 강제 에러 ID: {}", snowflakeId);
            throw new RuntimeException("DLQ로 보내용");
        }

        Boolean isNew = redisTemplate.opsForValue().setIfAbsent(snowflakeId, "processed", Duration.ofHours(24));

        if (Boolean.TRUE.equals(isNew)) {
            log.info("[신규] topic: {}, 내용: {}", topic, message.toString());
        } else {
            log.warn("[중복]: 이미 처리된 메시지. ID:{}", snowflakeId);
        }
    }
}
