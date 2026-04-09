package com.example.kafka_study;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Service;

import java.util.HashSet;
import java.util.Set;

@Slf4j
@Service
public class ConsumerService {

    // 실무의 Redis 역할을 임시로 대신할 Set 컬렉션 (멱등성 검증용 저장소)
    private final Set<String> processedTraceIds = new HashSet<>();

    /**
     * @RetryableTopic: 예외 발생 시 지정된 횟수만큼 재시도하고, 모두 실패하면 자동으로 DLT로 넘깁니다.
     * - attempts: 총 시도 횟수 (기본 처리 1번 + 재시도 2번 = 3)
     * - backoff: 재시도 대기 시간 (1초, 2초 늘려가며 백오프)
     */
    @RetryableTopic(
            attempts = "3",
            backoff = @Backoff(delay = 1000, multiplier = 2.0),
            autoCreateTopics = "false" // 토픽 수동 관리
    )
    @KafkaListener(topics = "practice-topic", groupId = "my-study-group")
    public void consumeWithIdempotency(
            ConsumerRecord<String, String> record,
            @Header(value = "X-Trace-Id", required = false) byte[] traceIdBytes) {

        String traceId = traceIdBytes != null ? new String(traceIdBytes) : "UNKNOWN";

        // 1. 멱등성 검증 (Idempotency Check)
        if (processedTraceIds.contains(traceId)) {
            log.warn("⚠️ [Consumer] 이미 처리된 트랜잭션입니다. 중복 처리를 스킵합니다. TraceId: {}", traceId);
            return; // 카프카에는 커밋(처리 완료)으로 알리고 로직만 스킵
        }

        log.info(" [Consumer] 정상 수신 - 메시지: {}, TraceId: {}", record.value(), traceId);

        // 2. 비즈니스 로직 처리 (의도적인 예외 발생 테스트)
        if (record.value().contains("error")) {
            log.error("💥 [Consumer] 비즈니스 로직 처리 중 치명적 에러 발생!");
            throw new RuntimeException("DB Timeout 예외 시뮬레이션");
        }

        // 3. 처리 성공 시 이력 저장 (SoftDelete 방식의 복구 포인트 확보와 유사한 개념)
        processedTraceIds.add(traceId);
        log.info("✅ [Consumer] 처리 완료 및 이력 적재 성공. TraceId: {}", traceId);
    }

    /**
     * 재시도 횟수를 모두 소진한 메시지는 이 메서드가 낚아챕니다. (Dead Letter Topic)
     */
    @DltHandler
    public void dltHandler(
            ConsumerRecord<String, String> record,
            @Header(value = "X-Trace-Id", required = false) byte[] traceIdBytes) {

        String traceId = traceIdBytes != null ? new String(traceIdBytes) : "UNKNOWN";
        log.error(" [DLT] 3번의 재시도 모두 실패! 실패 전용 토픽에 적재되었습니다. 알림 발송 로직 실행. 메시지: {}, TraceId: {}", record.value(), traceId);

        // 이곳에 슬랙(Slack) 알림, 관리자 DB 적재 등의 장애 대응 로직이 들어갑니다.

    }

    @KafkaListener(topics = "vip-order-topic", groupId = "vip-group")
    public void consumeVIPIdempotency(ConsumerRecord<String, String> record, @Header(value = "X-Trace-Id", required = false) byte[] traceIdBytes){
        // record 객체에서 게터(Getter)로 원하는 것을 다 꺼내 쓸 수 있습니다.
        String key = record.key();
        String value = record.value();
        int partition = record.partition();
        long offset = record.offset();
        long timestamp = record.timestamp();
        log.info("원본 레코드 해체 완료: 파티션={}, 오프셋={}, 키={}, 값={}",
                partition, offset, key, value);

    }
}
