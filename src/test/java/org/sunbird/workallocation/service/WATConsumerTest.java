package org.sunbird.workallocation.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;
import org.sunbird.workallocation.model.WorkAllocationDTOV2;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class WATConsumerTest {

    @Mock
    private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;

    @Mock
    private CbExtServerProperties cbExtServerProperties;

    @Mock
    private Producer producer;

    @Mock
    private CassandraOperation cassandraOperation;

    private WATConsumer watConsumer;

    private final ObjectMapper mapper = new ObjectMapper();

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        watConsumer = new WATConsumer();
        setField("outboundRequestHandlerService", outboundRequestHandlerService);
        setField("cbExtServerProperties", cbExtServerProperties);
        setField("producer", producer);
        setField("cassandraOperation", cassandraOperation);
        setField("telemetryEventTopicName", "telemetry-topic");

        when(cbExtServerProperties.getWatTelemetryEnv()).thenReturn("env1");
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = WATConsumer.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(watConsumer, value);
    }

    private Map<String, Object> baseWatObjMap() {
        Map<String, Object> watObjMap = new HashMap<>();
        watObjMap.put("id", "wo-1");
        watObjMap.put("status", "Draft");
        watObjMap.put("name", "Test WO");
        watObjMap.put("deptName", "dept");
        watObjMap.put("deptId", "dept1");
        watObjMap.put("updatedAt", 1700000000000L);
        return watObjMap;
    }

    private String toJson(Object obj) throws Exception {
        return mapper.writeValueAsString(obj);
    }

    // ---------- processMessage ----------

    @Test
    void processMessage_emptyWorkOrderList_noFurtherProcessing() throws Exception {
        Map<String, Object> kafkaValueMap = new HashMap<>();
        kafkaValueMap.put("workorderId", "wo-1");
        ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 0, 0, "key", toJson(kafkaValueMap));

        when(cassandraOperation.getRecordsByProperties(anyString(), eq(Constants.TABLE_WORK_ORDER), anyMap(), anyList()))
                .thenReturn(Collections.emptyList());

        watConsumer.processMessage(record);

        verify(producer, never()).push(anyString(), any());
    }

    @Test
    void processMessage_malformedOuterJson_isCaughtAndLogged() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 0, 0, "key", "not-valid-json");

        assertDoesNotThrow(() -> watConsumer.processMessage(record));

        verifyNoInteractions(producer);
    }

    @Test
    void processMessage_withUserIds_fetchesAllocationsAndPushesEvent() throws Exception {
        Map<String, Object> kafkaValueMap = new HashMap<>();
        kafkaValueMap.put("workorderId", "wo-1");
        ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 0, 0, "key", toJson(kafkaValueMap));

        Map<String, Object> watObjMap = baseWatObjMap();
        watObjMap.put("userIds", Arrays.asList("u1", "u2"));
        Map<String, Object> workOrderRow = new HashMap<>();
        workOrderRow.put(Constants.DATA, toJson(watObjMap));

        when(cassandraOperation.getRecordsByProperties(anyString(), eq(Constants.TABLE_WORK_ORDER), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(workOrderRow));

        WorkAllocationDTOV2 dto = new WorkAllocationDTOV2();
        dto.setId("wa-1");
        dto.setUserId("u1");
        Map<String, Object> waRow = new HashMap<>();
        waRow.put(Constants.DATA, toJson(dto));

        when(cassandraOperation.getRecordsByProperties(anyString(), eq(Constants.TABLE_WORK_ALLOCATION), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(waRow));

        watConsumer.processMessage(record);

        verify(producer, times(1)).push(eq("telemetry-topic"), any());
        verify(cassandraOperation, times(1)).insertBulkRecord(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_USER_WORK_ALLOCATION_MAPPING), anyList());
    }

    @Test
    void processMessage_withoutUserIds_skipsAllocationFetchButStillPushes() throws Exception {
        Map<String, Object> kafkaValueMap = new HashMap<>();
        kafkaValueMap.put("workorderId", "wo-1");
        ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 0, 0, "key", toJson(kafkaValueMap));

        Map<String, Object> watObjMap = baseWatObjMap();
        Map<String, Object> workOrderRow = new HashMap<>();
        workOrderRow.put(Constants.DATA, toJson(watObjMap));

        when(cassandraOperation.getRecordsByProperties(anyString(), eq(Constants.TABLE_WORK_ORDER), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(workOrderRow));

        watConsumer.processMessage(record);

        verify(producer, times(1)).push(eq("telemetry-topic"), any());
        verify(cassandraOperation, never()).getRecordsByProperties(anyString(), eq(Constants.TABLE_WORK_ALLOCATION), anyMap(), anyList());
    }

    @Test
    void processMessage_innerDataMalformed_isCaughtAndLogged() throws Exception {
        Map<String, Object> kafkaValueMap = new HashMap<>();
        kafkaValueMap.put("workorderId", "wo-1");
        ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 0, 0, "key", toJson(kafkaValueMap));

        Map<String, Object> workOrderRow = new HashMap<>();
        workOrderRow.put(Constants.DATA, "not-valid-json");

        when(cassandraOperation.getRecordsByProperties(anyString(), eq(Constants.TABLE_WORK_ORDER), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(workOrderRow));

        assertDoesNotThrow(() -> watConsumer.processMessage(record));

        verifyNoInteractions(producer);
    }

    @Test
    void processMessage_allocationRowMalformed_isSkippedButEventStillPushed() throws Exception {
        Map<String, Object> kafkaValueMap = new HashMap<>();
        kafkaValueMap.put("workorderId", "wo-1");
        ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 0, 0, "key", toJson(kafkaValueMap));

        Map<String, Object> watObjMap = baseWatObjMap();
        watObjMap.put("userIds", Collections.singletonList("u1"));
        Map<String, Object> workOrderRow = new HashMap<>();
        workOrderRow.put(Constants.DATA, toJson(watObjMap));

        when(cassandraOperation.getRecordsByProperties(anyString(), eq(Constants.TABLE_WORK_ORDER), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(workOrderRow));

        Map<String, Object> waRow = new HashMap<>();
        waRow.put(Constants.DATA, "not-valid-json");
        when(cassandraOperation.getRecordsByProperties(anyString(), eq(Constants.TABLE_WORK_ALLOCATION), anyMap(), anyList()))
                .thenReturn(Collections.singletonList(waRow));

        watConsumer.processMessage(record);

        verify(producer, times(1)).push(eq("telemetry-topic"), any());
    }

    // ---------- updateUserWorkOrderMappings ----------

    @Test
    void updateUserWorkOrderMappings_validList_insertsBulkRecord() {
        Map<String, Object> workOrderMap = new HashMap<>();
        workOrderMap.put("id", "wo-1");
        workOrderMap.put("status", "Draft");

        WorkAllocationDTOV2 dto1 = new WorkAllocationDTOV2();
        dto1.setId("wa-1");
        dto1.setUserId("u1");
        WorkAllocationDTOV2 dto2 = new WorkAllocationDTOV2();
        dto2.setId("wa-2");
        dto2.setUserId("u2");

        watConsumer.updateUserWorkOrderMappings(workOrderMap, Arrays.asList(dto1, dto2));

        verify(cassandraOperation, times(1)).insertBulkRecord(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_USER_WORK_ALLOCATION_MAPPING), anyList());
    }

    @Test
    void updateUserWorkOrderMappings_emptyList_doesNotInsert() {
        Map<String, Object> workOrderMap = new HashMap<>();
        workOrderMap.put("id", "wo-1");
        workOrderMap.put("status", "Draft");

        watConsumer.updateUserWorkOrderMappings(workOrderMap, new ArrayList<>());

        verify(cassandraOperation, never()).insertBulkRecord(anyString(), anyString(), anyList());
    }

    @Test
    void updateUserWorkOrderMappings_blankStatus_doesNotInsert() {
        Map<String, Object> workOrderMap = new HashMap<>();
        workOrderMap.put("id", "wo-1");
        workOrderMap.put("status", "");

        WorkAllocationDTOV2 dto1 = new WorkAllocationDTOV2();
        dto1.setId("wa-1");
        dto1.setUserId("u1");

        watConsumer.updateUserWorkOrderMappings(workOrderMap, Collections.singletonList(dto1));

        verify(cassandraOperation, never()).insertBulkRecord(anyString(), anyString(), anyList());
    }

    @Test
    void updateUserWorkOrderMappings_dtoMissingUserIdOrId_isSkippedFromMapping() {
        Map<String, Object> workOrderMap = new HashMap<>();
        workOrderMap.put("id", "wo-1");
        workOrderMap.put("status", "Draft");

        WorkAllocationDTOV2 dtoNoUser = new WorkAllocationDTOV2();
        dtoNoUser.setId("wa-1");
        WorkAllocationDTOV2 dtoNoId = new WorkAllocationDTOV2();
        dtoNoId.setUserId("u1");

        assertDoesNotThrow(() -> watConsumer.updateUserWorkOrderMappings(workOrderMap, Arrays.asList(dtoNoUser, dtoNoId)));

        // Both entries are filtered out individually, but the outer guard still calls
        // insertBulkRecord once, with an empty mapping list.
        verify(cassandraOperation, times(1)).insertBulkRecord(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_USER_WORK_ALLOCATION_MAPPING), eq(Collections.emptyList()));
    }

    @Test
    void updateUserWorkOrderMappings_exceptionIsCaughtAndLogged() {
        Map<String, Object> workOrderMap = new HashMap<>();
        workOrderMap.put("id", "wo-1");
        workOrderMap.put("status", "Draft");

        WorkAllocationDTOV2 dto1 = new WorkAllocationDTOV2();
        dto1.setId("wa-1");
        dto1.setUserId("u1");

        org.mockito.Mockito.doThrow(new RuntimeException("db failure"))
                .when(cassandraOperation).insertBulkRecord(anyString(), anyString(), anyList());

        assertDoesNotThrow(() -> watConsumer.updateUserWorkOrderMappings(workOrderMap, Collections.singletonList(dto1)));
    }
}
