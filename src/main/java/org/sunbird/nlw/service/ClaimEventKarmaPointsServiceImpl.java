package org.sunbird.nlw.service;

import org.springframework.stereotype.Service;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.core.producer.Producer;

import java.util.HashMap;
import java.util.Map;

@Service
public class ClaimEventKarmaPointsServiceImpl {


    private final Producer producer;

    private final CbExtServerProperties serverProperties;

    public ClaimEventKarmaPointsServiceImpl(Producer producer, CbExtServerProperties serverProperties) {
        this.producer = producer;
        this.serverProperties = serverProperties;
    }

    public void generateKarmaPointEventAndPushToKafka(String userId, String eventId, String batchId, long ets) {

        Map<String, Object> objectMap = new HashMap<>();
        objectMap.put("user_id", userId);
        objectMap.put("ets", ets);
        objectMap.put("event_id", eventId);
        objectMap.put("batch_id", batchId);

        producer.pushWithKey(serverProperties.getUserEventKarmaPointTopic(), objectMap, userId);

    }
}
