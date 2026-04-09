package com.example.kafka_study.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

@Slf4j
@Configuration
@EnableKafkaStreams
public class KafkaStreamsConfig {

    /**
     * StreamsBuilder를 주입받아 데이터 처리 파이프라인(Topology)을 설계합니다.
     */
    @Bean
    public KStream<String, String> vipOrderStream(StreamsBuilder builder) {

        // 1. Source Node (입구): "order-topic"에서 흐르는 데이터를 읽어옵니다.
        KStream<String, String> sourceStream = builder.stream("order-topic");

        // 2. Processor Node (가공): 데이터를 실시간으로 변환합니다.
        sourceStream
                // 조건: 메시지 값(Value)에 "VIP"라는 단어가 포함된 것만 통과 (Filter)
                .filter((key, value) -> value != null && value.contains("VIP"))

                // 변환: 통과된 메시지 앞에 "[긴급]" 이라는 문자열을 붙임 (Map)
                .mapValues(value -> "[긴급] 처리 요망: " + value)

                // 로그 출력을 위해 중간에 값을 가로채기 (Peek)
                .peek((key, value) -> log.info("💎 VIP 주문 감지: Key={}, Value={}", key, value))

                // 3. Sink Node (출구): 가공이 끝난 데이터를 "vip-order-topic"으로 실시간 전송합니다.
                .to("vip-order-topic");

        return sourceStream;
    }
}
