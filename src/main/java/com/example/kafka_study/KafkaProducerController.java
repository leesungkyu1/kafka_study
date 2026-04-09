package com.example.kafka_study;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/kafka")
@RequiredArgsConstructor
public class KafkaProducerController {

    private final ProducerService producerService;

    @PostMapping("/send")
    public ResponseEntity<String> sendMessage(
            @RequestParam(required = false) String key,
            @RequestParam String message
    ){

        producerService.sendMessageWithRaceId(key, message);
        return ResponseEntity.ok("메시지가 성공적으로 카프카로 전송되었습니다. (Key: " + key + ")");
    }
}
