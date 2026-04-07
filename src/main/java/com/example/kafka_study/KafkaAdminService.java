package com.example.kafka_study;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewPartitions;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;

@Slf4j
@Service
@RequiredArgsConstructor
public class KafkaAdminService {

    private final KafkaAdmin kafkaAdmin;

    public void increasePartitions(String topicName, int newPartitionCount){
        try(AdminClient adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties())){
            Map<String, NewPartitions> newPartitionsMap = new HashMap<>();

            newPartitionsMap.put(topicName, NewPartitions.increaseTo(newPartitionCount));

            adminClient.createPartitions(newPartitionsMap).all().get();
            log.info(" 토픽 [{}]의 파티션이 {}개로 성공적으로 증가되었습니다.", topicName, newPartitionCount);
        } catch (ExecutionException | InterruptedException e) {
            log.error("파티션 증가 중 오류 발생", e);
        }
    }
}
