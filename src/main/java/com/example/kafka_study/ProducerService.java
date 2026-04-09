package com.example.kafka_study;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class ProducerService {


    private final KafkaTemplate<String, String> kafkaTemplate;

    private static final String TOPIC_NAME = "order-topic";

    public void sendMessage(String key, String message){
        log.info("Produce Message - Key: {}, Value: {}", key, message);

        // Key가 null이면 라운드 로빈(Sticky), Key가 있으면 해싱되어 특정 파티션으로 갑니다.
        kafkaTemplate.send(TOPIC_NAME, key, message);
    }

    public void sendMessageWithRaceId(String key, String message){
        //분산 환경 추적 및 중복 방지를 위한 고유 ID 생성(Gateway에서 넘어온 값으로 대체 가능)
        String traceId = UUID.randomUUID().toString();

        //Topic, Partition(null), Key, Value를 담은 Record 객체 생성
        ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC_NAME, null, key, message);

        // 카프카 메시지 헤더에 트랜잭션 ID 주입
        record.headers().add("X-Trace-Id", traceId.getBytes(StandardCharsets.UTF_8));

        log.info("🚀 [Producer] 메시지 발행 완료 - Key: {}, Topic:{},  TraceId: {}", key, TOPIC_NAME, traceId);
        kafkaTemplate.send(record);
    }
}
