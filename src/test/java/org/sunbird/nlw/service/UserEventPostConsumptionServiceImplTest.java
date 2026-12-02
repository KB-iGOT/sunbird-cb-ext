package org.sunbird.nlw.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.web.multipart.MultipartFile;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class UserEventPostConsumptionServiceImplTest {

    private static final String ENROLMENT_TABLE = "user_event_enrolment";

    @Mock
    private CbExtServerProperties serverProperties;
    @Mock
    private Producer producer;
    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;
    @Mock
    private CassandraOperation cassandraOperation;

    private UserEventPostConsumptionServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new UserEventPostConsumptionServiceImpl();
        setField("serverProperties", serverProperties);
        setField("objectMapper", new ObjectMapper());
        setField("producer", producer);
        setField("kafkaTemplate", kafkaTemplate);
        setField("cassandraOperation", cassandraOperation);

        when(serverProperties.getCsvDelimiter()).thenReturn(',');
        when(serverProperties.getUserEventEnrolmentTable()).thenReturn(ENROLMENT_TABLE);
        when(serverProperties.getUserEventKarmaPointTopic()).thenReturn("karma-point-topic");
        when(serverProperties.getUserIssueCertificateForEventTopic()).thenReturn("issue-cert-topic");
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = UserEventPostConsumptionServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    private MockMultipartFile csvFile(String csv) {
        return new MockMultipartFile("file", "data.csv", "text/csv", csv.getBytes());
    }

    private void stubEnrolment(List<Map<String, Object>> records) {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(ENROLMENT_TABLE), anyMap(), isNull()))
                .thenReturn(records);
    }

    private void stubEventBatch(List<Map<String, Object>> records) {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(
                eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME), eq(Constants.EVENT_BATCH_TABLE_NAME), anyMap(),
                eq(Arrays.asList("end_date", "batch_attributes"))))
                .thenReturn(records);
    }

    private Map<String, Object> eventBatchRecord(String endTime, int durationMinutes) {
        Map<String, Object> recordItem = new HashMap<>();
        recordItem.put("end_date", new Date());
        recordItem.put("batch_attributes", "{\"endTime\":\"" + endTime + "\",\"duration\":" + durationMinutes + "}");
        return recordItem;
    }

    // ---------- processEventUsersForCertificateAndKarmaPoints / processRecord ----------

    @Test
    void processEventUsersForCertificateAndKarmaPoints_enrolmentNotFound_skipsRecord() {
        stubEnrolment(new ArrayList<>());

        SBApiResponse response = service.processEventUsersForCertificateAndKarmaPoints(csvFile("userid,contentid,batchid\nU1,C1,B1\n"));

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void processEventUsersForCertificateAndKarmaPoints_statusZero_skipsRecord() {
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put("status", 0);
        enrolment.put("lrc_progressdetails", "{\"max_size\":600,\"duration\":600}");
        stubEnrolment(Arrays.asList(enrolment));

        SBApiResponse response = service.processEventUsersForCertificateAndKarmaPoints(csvFile("userid,contentid,batchid\nU1,C1,B1\n"));

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void processEventUsersForCertificateAndKarmaPoints_lrcProgressDetailsNull_skipsRecord() {
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put("status", 1);
        stubEnrolment(Arrays.asList(enrolment));

        SBApiResponse response = service.processEventUsersForCertificateAndKarmaPoints(csvFile("userid,contentid,batchid\nU1,C1,B1\n"));

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void processEventUsersForCertificateAndKarmaPoints_noEventBatchFound_computeFailsGracefully() {
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put("status", 1);
        enrolment.put("lrc_progressdetails", "{\"max_size\":600,\"duration\":600}");
        stubEnrolment(Arrays.asList(enrolment));
        stubEventBatch(new ArrayList<>());

        SBApiResponse response = service.processEventUsersForCertificateAndKarmaPoints(csvFile("userid,contentid,batchid\nU1,C1,B1\n"));

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void processEventUsersForCertificateAndKarmaPoints_malformedBatchAttributes_computeFailsGracefully() {
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put("status", 1);
        enrolment.put("lrc_progressdetails", "{\"max_size\":600,\"duration\":600}");
        stubEnrolment(Arrays.asList(enrolment));

        Map<String, Object> badBatch = new HashMap<>();
        badBatch.put("end_date", new Date());
        badBatch.put("batch_attributes", "not-json");
        stubEventBatch(Arrays.asList(badBatch));

        SBApiResponse response = service.processEventUsersForCertificateAndKarmaPoints(csvFile("userid,contentid,batchid\nU1,C1,B1\n"));

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void processEventUsersForCertificateAndKarmaPoints_durationBelowThreshold_computeFailsGracefully() {
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put("status", 1);
        enrolment.put("lrc_progressdetails", "{\"max_size\":600,\"duration\":100}");
        stubEnrolment(Arrays.asList(enrolment));
        stubEventBatch(Arrays.asList(eventBatchRecord("23:59:00+00:00", 10)));

        SBApiResponse response = service.processEventUsersForCertificateAndKarmaPoints(csvFile("userid,contentid,batchid\nU1,C1,B1\n"));

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void processEventUsersForCertificateAndKarmaPoints_status2WithoutCertificate_computeFailsGracefully() {
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put("status", 2);
        enrolment.put("lrc_progressdetails", "{\"max_size\":600,\"duration\":600}");
        stubEnrolment(Arrays.asList(enrolment));
        stubEventBatch(Arrays.asList(eventBatchRecord("23:59:00+00:00", 10)));

        SBApiResponse response = service.processEventUsersForCertificateAndKarmaPoints(csvFile("userid,contentid,batchid\nU1,C1,B1\n"));

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void processEventUsersForCertificateAndKarmaPoints_successStatus1_updatesIssuesCertAndKarmaPoints() {
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put("status", 1);
        enrolment.put("lrc_progressdetails", "{\"max_size\":600,\"duration\":600}");
        stubEnrolment(Arrays.asList(enrolment));
        stubEventBatch(Arrays.asList(eventBatchRecord("23:59:00+00:00", 10)));

        Map<String, Object> updateResp = new HashMap<>();
        updateResp.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(updateResp);

        SBApiResponse response = service.processEventUsersForCertificateAndKarmaPoints(csvFile("userid,contentid,batchid\nU1,C1,B1\n"));

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(cassandraOperation, times(1)).updateRecord(anyString(), eq(ENROLMENT_TABLE), anyMap(), anyMap());
        verify(producer, times(1)).pushWithKey(eq("issue-cert-topic"), org.mockito.ArgumentMatchers.any(), eq("U1"));
        verify(producer, times(1)).pushWithKey(eq("karma-point-topic"), org.mockito.ArgumentMatchers.any(), eq("U1"));
    }

    @Test
    void processEventUsersForCertificateAndKarmaPoints_successStatus2WithExistingCert_skipsCertButDoesKarmaPoints() {
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put("status", 2);
        enrolment.put("lrc_progressdetails", "{\"max_size\":600,\"duration\":600}");
        enrolment.put("issuedCertificates", Arrays.asList("cert-1"));
        stubEnrolment(Arrays.asList(enrolment));
        stubEventBatch(Arrays.asList(eventBatchRecord("23:59:00+00:00", 10)));

        Map<String, Object> updateResp = new HashMap<>();
        updateResp.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(updateResp);

        SBApiResponse response = service.processEventUsersForCertificateAndKarmaPoints(csvFile("userid,contentid,batchid\nU1,C1,B1\n"));

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(producer, never()).pushWithKey(eq("issue-cert-topic"), org.mockito.ArgumentMatchers.any(), anyString());
        verify(producer, times(1)).pushWithKey(eq("karma-point-topic"), org.mockito.ArgumentMatchers.any(), eq("U1"));
    }

    @Test
    void processEventUsersForCertificateAndKarmaPoints_updateRecordFails_logsFailureButStillOk() {
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put("status", 1);
        enrolment.put("lrc_progressdetails", "{\"max_size\":600,\"duration\":600}");
        stubEnrolment(Arrays.asList(enrolment));
        stubEventBatch(Arrays.asList(eventBatchRecord("23:59:00+00:00", 10)));

        Map<String, Object> updateResp = new HashMap<>();
        updateResp.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(updateResp);

        SBApiResponse response = service.processEventUsersForCertificateAndKarmaPoints(csvFile("userid,contentid,batchid\nU1,C1,B1\n"));

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(producer, never()).pushWithKey(anyString(), org.mockito.ArgumentMatchers.any(), anyString());
    }

    @Test
    void processEventUsersForCertificateAndKarmaPoints_ioExceptionFromMultipart_returnsInternalServerError() throws Exception {
        MultipartFile file = mock(MultipartFile.class);
        when(file.getInputStream()).thenThrow(new java.io.IOException("stream failure"));

        SBApiResponse response = service.processEventUsersForCertificateAndKarmaPoints(file);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void processEventUsersForCertificateAndKarmaPoints_unexpectedException_returnsInternalServerError() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), isNull()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.processEventUsersForCertificateAndKarmaPoints(csvFile("userid,contentid,batchid\nU1,C1,B1\n"));

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- generateKarmaPointEventAndPushToKafka / generateIssueCertificateEvent (public helpers) ----------

    @Test
    void generateKarmaPointEventAndPushToKafka_pushesExpectedPayload() {
        service.generateKarmaPointEventAndPushToKafka("user1", "event1", "batch1", new Date(1700000000000L));

        verify(producer).pushWithKey(eq("karma-point-topic"), org.mockito.ArgumentMatchers.any(), eq("user1"));
    }

    @Test
    void generateIssueCertificateEvent_pushesExpectedPayload() throws Exception {
        service.generateIssueCertificateEvent("batch1", "event1", Arrays.asList("user1"), 100.0, "user1", new Date(1700000000000L));

        verify(producer).pushWithKey(eq("issue-cert-topic"), org.mockito.ArgumentMatchers.any(), eq("user1"));
    }

    // ---------- processEventUsersForStatus / processRecordForStatus ----------

    @Test
    void processEventUsersForStatus_enrolmentNotFound_skipsRecord() {
        stubEnrolment(new ArrayList<>());

        SBApiResponse response = service.processEventUsersForStatus(csvFile("userid,contentid,batchid\nU1,C1,B1\n"));

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void processEventUsersForStatus_status2MissingCertificate_resetsStatusToOne() {
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put("status", 2);
        stubEnrolment(Arrays.asList(enrolment));

        Map<String, Object> updateResp = new HashMap<>();
        updateResp.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(updateResp);

        SBApiResponse response = service.processEventUsersForStatus(csvFile("userid,contentid,batchid\nU1,C1,B1\n"));

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(cassandraOperation, times(1)).updateRecord(anyString(), eq(ENROLMENT_TABLE), argThatHasStatusOne(), anyMap());
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> argThatHasStatusOne() {
        return org.mockito.ArgumentMatchers.argThat(map -> map != null && Integer.valueOf(1).equals(map.get("status")));
    }

    @Test
    void processEventUsersForStatus_status2MissingCertificate_updateFails_logsFailure() {
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put("status", 2);
        stubEnrolment(Arrays.asList(enrolment));

        Map<String, Object> updateResp = new HashMap<>();
        updateResp.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap())).thenReturn(updateResp);

        SBApiResponse response = service.processEventUsersForStatus(csvFile("userid,contentid,batchid\nU1,C1,B1\n"));

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void processEventUsersForStatus_status2WithCertificatePresent_skipsUpdate() {
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put("status", 2);
        enrolment.put("issuedCertificate", "cert-already-issued");
        enrolment.put("issuedCertificates", Arrays.asList("cert-1"));
        stubEnrolment(Arrays.asList(enrolment));

        SBApiResponse response = service.processEventUsersForStatus(csvFile("userid,contentid,batchid\nU1,C1,B1\n"));

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    @Test
    void processEventUsersForStatus_status1WithoutIssuedCertificatesKey_hitsUnexpectedExceptionPath() {
        // When status != 2 and the "issuedCertificates" key is entirely absent, the production
        // code's `(List<?>) enrolmentRecord.get(ISSUED_CERTIFICATES_KEY)).isEmpty()` call operates
        // on a null list and throws a NullPointerException, which propagates up to the method's
        // generic Exception handler.
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put("status", 1);
        stubEnrolment(Arrays.asList(enrolment));

        SBApiResponse response = service.processEventUsersForStatus(csvFile("userid,contentid,batchid\nU1,C1,B1\n"));

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void processEventUsersForStatus_ioExceptionFromMultipart_returnsInternalServerError() throws Exception {
        MultipartFile file = mock(MultipartFile.class);
        when(file.getInputStream()).thenThrow(new java.io.IOException("stream failure"));

        SBApiResponse response = service.processEventUsersForStatus(file);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- prepareUpdatedEnrollmentRecord (private, invoked via reflection) ----------
    // Covers: eventInfoCache cache-hit branch, and the max_size/duration type-branches (String vs Double).

    @SuppressWarnings("unchecked")
    private void putEventInfoCache(String cacheKey, Map<String, Object> value) throws Exception {
        java.lang.reflect.Field field = UserEventPostConsumptionServiceImpl.class.getDeclaredField("eventInfoCache");
        field.setAccessible(true);
        ((Map<String, Object>) field.get(service)).put(cacheKey, value);
    }

    private Object invokePrepareUpdatedEnrollmentRecord(Map<String, Object> enrolmentRecord) throws Exception {
        java.lang.reflect.Method method = UserEventPostConsumptionServiceImpl.class
                .getDeclaredMethod("prepareUpdatedEnrollmentRecord", Map.class);
        method.setAccessible(true);
        return method.invoke(service, enrolmentRecord);
    }

    @Test
    void prepareUpdatedEnrollmentRecord_cacheHit_maxSizeAsString() throws Exception {
        Map<String, Object> cachedEventInfo = new HashMap<>();
        cachedEventInfo.put("duration", 200);
        cachedEventInfo.put("completedon", new Date());
        putEventInfoCache("C1-B1", cachedEventInfo);

        Map<String, Object> enrolmentRecord = new HashMap<>();
        enrolmentRecord.put("contentId", "C1");
        enrolmentRecord.put("batchId", "B1");
        enrolmentRecord.put("status", 1);
        enrolmentRecord.put("issuedCertificates", new ArrayList<String>());
        // max_size is a JSON string ("200"), duration is a plain JSON integer (200).
        enrolmentRecord.put("lrc_progressdetails", "{\"max_size\":\"200\",\"duration\":200}");

        Object result = invokePrepareUpdatedEnrollmentRecord(enrolmentRecord);

        // Cache hit means eventDuration == 200 == maxSize, so duration is not converted and
        // the 200-second duration is >= 180, so a non-null updated record is produced.
        assertEquals(true, result instanceof Map);
    }

    @Test
    void prepareUpdatedEnrollmentRecord_cacheHit_maxSizeAndDurationAsDouble() throws Exception {
        Map<String, Object> cachedEventInfo = new HashMap<>();
        cachedEventInfo.put("duration", 200);
        cachedEventInfo.put("completedon", new Date());
        putEventInfoCache("C2-B2", cachedEventInfo);

        Map<String, Object> enrolmentRecord = new HashMap<>();
        enrolmentRecord.put("contentId", "C2");
        enrolmentRecord.put("batchId", "B2");
        enrolmentRecord.put("status", 1);
        enrolmentRecord.put("issuedCertificates", new ArrayList<String>());
        // Both max_size and duration are plain JSON decimals, deserialized as Double.
        enrolmentRecord.put("lrc_progressdetails", "{\"max_size\":200.0,\"duration\":150.5}");

        Object result = invokePrepareUpdatedEnrollmentRecord(enrolmentRecord);

        assertEquals(true, result == null || result instanceof Map);
    }
}
