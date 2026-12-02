package org.sunbird.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestTemplate;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.consumer.security.EncryptionService;
import org.sunbird.storage.service.StorageService;

import java.io.File;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class KafkaConsumerTest {

    @Mock
    private CassandraOperation cassandraOperation;

    @Mock
    private RestTemplate restTemplate;

    @Mock
    private StorageService storageService;

    @Mock
    private CbExtServerProperties serverProperties;

    @Mock
    private EncryptionService encryptionService;

    @Mock
    private KafkaProducer kafkaProducer;

    private KafkaConsumer kafkaConsumer;

    private final List<String> filesToCleanUp = new ArrayList<>();

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        kafkaConsumer = new KafkaConsumer();
        setField("cassandraOperation", cassandraOperation);
        setField("mapper", new ObjectMapper());
        setField("restTemplate", restTemplate);
        setField("storageService", storageService);
        setField("serverProperties", serverProperties);
        setField("encryptionService", encryptionService);
        setField("kafkaProducer", kafkaProducer);

        when(serverProperties.getPublicUserAssessmentTableName()).thenReturn("public_user_assessment");
        when(serverProperties.getSpringKafkaPublicAssessmentNotificationTopicName()).thenReturn("notify-topic");
        when(serverProperties.getPublicAssessmentCloudCertificateFolderName()).thenReturn("certs");
        when(serverProperties.getCloudProfileImageContainerName()).thenReturn("container");
        when(serverProperties.getCertRegistryServiceBaseUrl()).thenReturn("http://cert-registry");
        when(serverProperties.getCertRegistryCertificateDownloadUrl()).thenReturn("/download/");
        when(serverProperties.getPdfGeneratorServiceBaseUrl()).thenReturn("http://pdf-gen");
        when(serverProperties.getPdfGeneratorSvgToPdfUrl()).thenReturn("/svg-to-pdf");

        // The hard-coded "/tmp" path used internally by publicUserCertificateDownload resolves
        // under Windows to the current drive's root \tmp directory; ensure it exists and is writable.
        new File("/tmp").mkdirs();
    }

    @AfterEach
    void cleanUp() {
        for (String path : filesToCleanUp) {
            new File(path).delete();
        }
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = KafkaConsumer.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(kafkaConsumer, value);
    }

    private Object invokePrivate(String methodName, Class<?>[] paramTypes, Object... args) throws Throwable {
        Method method = KafkaConsumer.class.getDeclaredMethod(methodName, paramTypes);
        method.setAccessible(true);
        try {
            return method.invoke(kafkaConsumer, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private void invokeInitiate(String data) throws Throwable {
        invokePrivate("initiatePublicAssessmentCertificateEmailNotification", new Class[]{String.class}, data);
    }

    private Object invokeDownload(String certificateId) throws Throwable {
        return invokePrivate("publicUserCertificateDownload", new Class[]{String.class}, certificateId);
    }

    private Map<String, Object> baseEnrollMap() {
        Map<String, Object> map = new HashMap<>();
        map.put(Constants.PUBLIC_USER_ID, "user@example.com");
        map.put(Constants.COURSE_ID_LOWER, "course-1");
        map.put(Constants.PUBLIC_ASSESSMENT_ID, "assess-1");
        return map;
    }

    private String toJson(Map<String, Object> map) throws Exception {
        return new ObjectMapper().writeValueAsString(map);
    }

    // ---------- publicAssessmentCertificateEmailNotification (public listener) ----------

    @Test
    void publicAssessmentCertificateEmailNotification_blankValue_logsErrorNoProcessing() throws Exception {
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>("topic", 0, 0, "key", "");

        kafkaConsumer.publicAssessmentCertificateEmailNotification(consumerRecord);

        verifyNoInteractions(cassandraOperation);
    }

    @Test
    void publicAssessmentCertificateEmailNotification_nullValue_logsErrorNoProcessing() throws Exception {
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>("topic", 0, 0, "key", null);

        kafkaConsumer.publicAssessmentCertificateEmailNotification(consumerRecord);

        verifyNoInteractions(cassandraOperation);
    }

    @Test
    void publicAssessmentCertificateEmailNotification_valueAccessThrows_isCaughtAndLogged() throws Exception {
        @SuppressWarnings("unchecked")
        ConsumerRecord<String, String> consumerRecord = mock(ConsumerRecord.class);
        when(consumerRecord.value()).thenThrow(new RuntimeException("boom"));

        kafkaConsumer.publicAssessmentCertificateEmailNotification(consumerRecord);

        verifyNoInteractions(cassandraOperation);
    }

    @Test
    void publicAssessmentCertificateEmailNotification_validValue_eventuallyInvokesCassandraLookup() throws Exception {
        when(encryptionService.encryptData(anyString())).thenReturn("encrypted-email");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null), eq(1)))
                .thenReturn(Collections.emptyList());

        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>("topic", 0, 0, "key", toJson(baseEnrollMap()));

        kafkaConsumer.publicAssessmentCertificateEmailNotification(consumerRecord);

        verify(cassandraOperation, timeout(2000)).getRecordsByPropertiesWithoutFiltering(
                eq(Constants.KEYSPACE_SUNBIRD), eq("public_user_assessment"), anyMap(), eq(null), eq(1));
    }

    // ---------- static helper methods ----------

    @Test
    void cleanInvalidStyles_replacesInlineBlockWithInline() {
        String svg = "<rect style=\"display: inline-block;\"/>";
        String result = KafkaConsumer.cleanInvalidStyles(svg);
        assertEquals("<rect style=\"display: inline;\"/>", result);
    }

    @Test
    void cleanInvalidStyles_noMatch_returnsUnchanged() {
        String svg = "<rect style=\"color: red;\"/>";
        assertEquals(svg, KafkaConsumer.cleanInvalidStyles(svg));
    }

    @Test
    void removeImageTags_stripsImageElements() {
        String svg = "<svg><image href=\"x.png\"/><circle/></svg>";
        String result = KafkaConsumer.removeImageTags(svg);
        assertEquals("<svg><circle/></svg>", result);
    }

    @Test
    void removeImageTags_noImageTags_returnsUnchanged() {
        String svg = "<svg><circle/></svg>";
        assertEquals(svg, KafkaConsumer.removeImageTags(svg));
    }

    // ---------- generatePdfFromSvg (public) ----------

    @Test
    void generatePdfFromSvg_okStatus_writesBytesToOutputFile() throws Exception {
        byte[] pdfBytes = "pdf-content".getBytes();
        when(restTemplate.exchange(anyString(), eq(HttpMethod.POST), any(), eq(byte[].class)))
                .thenReturn(new ResponseEntity<>(pdfBytes, HttpStatus.OK));

        String outputPath = System.getProperty("java.io.tmpdir") + File.separator + "kc-test-" + System.nanoTime() + ".pdf";
        filesToCleanUp.add(outputPath);

        kafkaConsumer.generatePdfFromSvg("<svg/>", "pdf", outputPath);

        File file = new File(outputPath);
        assertTrue(file.exists());
        assertTrue(file.length() > 0);
    }

    @Test
    void generatePdfFromSvg_nonOkStatus_doesNotWriteFile() throws Exception {
        when(restTemplate.exchange(anyString(), eq(HttpMethod.POST), any(), eq(byte[].class)))
                .thenReturn(new ResponseEntity<>(HttpStatus.INTERNAL_SERVER_ERROR));

        String outputPath = System.getProperty("java.io.tmpdir") + File.separator + "kc-test-" + System.nanoTime() + ".pdf";
        filesToCleanUp.add(outputPath);

        kafkaConsumer.generatePdfFromSvg("<svg/>", "pdf", outputPath);

        assertFalse(new File(outputPath).exists());
    }

    @Test
    void generatePdfFromSvg_restTemplateThrows_isCaughtAndSwallowed() {
        when(restTemplate.exchange(anyString(), eq(HttpMethod.POST), any(), eq(byte[].class)))
                .thenThrow(new RuntimeException("pdf service down"));

        String outputPath = System.getProperty("java.io.tmpdir") + File.separator + "kc-test-" + System.nanoTime() + ".pdf";
        filesToCleanUp.add(outputPath);

        assertDoesNotThrow(() -> kafkaConsumer.generatePdfFromSvg("<svg/>", "pdf", outputPath));
    }

    private static void assertDoesNotThrow(org.junit.jupiter.api.function.Executable executable) {
        org.junit.jupiter.api.Assertions.assertDoesNotThrow(executable);
    }

    // ---------- initiatePublicAssessmentCertificateEmailNotification (private, via reflection) ----------

    @Test
    void initiate_malformedJson_isCaughtAndLogged() throws Throwable {
        invokeInitiate("not-a-valid-json-payload");

        verifyNoInteractions(cassandraOperation);
    }

    @Test
    void initiate_emptyMasterDataList_doesNoFurtherProcessing() throws Throwable {
        when(encryptionService.encryptData(anyString())).thenReturn("encrypted-email");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null), eq(1)))
                .thenReturn(Collections.emptyList());

        invokeInitiate(toJson(baseEnrollMap()));

        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
        verifyNoInteractions(kafkaProducer);
    }

    @Test
    void initiate_certPublicUrlAlreadyPresent_logsAndSkipsDownload() throws Throwable {
        when(encryptionService.encryptData(anyString())).thenReturn("encrypted-email");

        Map<String, Object> dbData = new HashMap<>();
        dbData.put(Constants.CERT_PUBLICURL, "http://already-present.url/cert.pdf");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null), eq(1)))
                .thenReturn(Collections.singletonList(dbData));

        invokeInitiate(toJson(baseEnrollMap()));

        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
        verifyNoInteractions(kafkaProducer);
    }

    @Test
    void initiate_certificateIdBlank_logsAndSkipsDownload() throws Throwable {
        when(encryptionService.encryptData(anyString())).thenReturn("encrypted-email");

        Map<String, Object> dbData = new HashMap<>();
        // No issuedCertificates and no cert_publicurl -> certificateId stays blank.
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null), eq(1)))
                .thenReturn(Collections.singletonList(dbData));

        invokeInitiate(toJson(baseEnrollMap()));

        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
        verifyNoInteractions(kafkaProducer);
    }

    @Test
    void initiate_issuedCertificatesMissingIdentifier_treatsCertificateIdAsBlank() throws Throwable {
        when(encryptionService.encryptData(anyString())).thenReturn("encrypted-email");

        Map<String, Object> dbData = new HashMap<>();
        Map<String, Object> certWithoutIdentifier = new HashMap<>();
        dbData.put("issuedCertificates", Collections.singletonList(certWithoutIdentifier));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null), eq(1)))
                .thenReturn(Collections.singletonList(dbData));

        invokeInitiate(toJson(baseEnrollMap()));

        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
        verifyNoInteractions(kafkaProducer);
    }

    @Test
    void initiate_downloadFails_isCaughtAndLogged_noUpdateOrPush() throws Throwable {
        when(encryptionService.encryptData(anyString())).thenReturn("encrypted-email");

        Map<String, Object> cert = new HashMap<>();
        cert.put(Constants.IDENTIFIER, "cert-fail");
        Map<String, Object> dbData = new HashMap<>();
        dbData.put("issuedCertificates", Collections.singletonList(cert));
        dbData.put(Constants.START_TIME, "2024-01-01");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null), eq(1)))
                .thenReturn(Collections.singletonList(dbData));

        // Certificate registry lookup itself fails -> publicUserCertificateDownload throws.
        when(restTemplate.exchange(anyString(), eq(HttpMethod.GET), any(), eq(JsonNode.class)))
                .thenThrow(new RuntimeException("registry unavailable"));

        invokeInitiate(toJson(baseEnrollMap()));

        verify(cassandraOperation, never()).updateRecord(anyString(), anyString(), anyMap(), anyMap());
        verifyNoInteractions(kafkaProducer);
    }

    @Test
    void initiate_fullSuccessPath_updatesRecordAndPushesNotification() throws Throwable {
        when(encryptionService.encryptData(anyString())).thenReturn("encrypted-email");

        String certificateId = "cert-success-" + System.nanoTime();
        Map<String, Object> cert = new HashMap<>();
        cert.put(Constants.IDENTIFIER, certificateId);
        Map<String, Object> dbData = new HashMap<>();
        dbData.put("issuedCertificates", Collections.singletonList(cert));
        dbData.put(Constants.START_TIME, "2024-01-01");
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), eq(null), eq(1)))
                .thenReturn(Collections.singletonList(dbData));

        ObjectMapper realMapper = new ObjectMapper();
        Map<String, Object> printUriResult = new HashMap<>();
        printUriResult.put("printUri", "<svg>certificate</svg>");
        Map<String, Object> registryBody = new HashMap<>();
        registryBody.put("result", printUriResult);
        JsonNode registryJson = realMapper.convertValue(registryBody, JsonNode.class);
        when(restTemplate.exchange(anyString(), eq(HttpMethod.GET), any(), eq(JsonNode.class)))
                .thenReturn(new ResponseEntity<>(registryJson, HttpStatus.OK));

        when(restTemplate.exchange(anyString(), eq(HttpMethod.POST), any(), eq(byte[].class)))
                .thenReturn(new ResponseEntity<>("pdf-bytes".getBytes(), HttpStatus.OK));

        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.getResult().put(Constants.URL, "http://cdn/" + certificateId + ".pdf");
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(new HashMap<>());

        filesToCleanUp.add("/tmp/" + certificateId + "_certificate.pdf");

        invokeInitiate(toJson(baseEnrollMap()));

        verify(cassandraOperation).updateRecord(
                eq(Constants.KEYSPACE_SUNBIRD), eq("public_user_assessment"), anyMap(), anyMap());
        verify(kafkaProducer).push(eq("notify-topic"), any());
    }

    // ---------- publicUserCertificateDownload (private, via reflection) ----------

    @Test
    void download_registryLookupNon2xx_throwsRuntimeException() throws Throwable {
        when(restTemplate.exchange(anyString(), eq(HttpMethod.GET), any(), eq(JsonNode.class)))
                .thenReturn(new ResponseEntity<>(HttpStatus.NOT_FOUND));

        String certId = "cert-notfound-" + System.nanoTime();
        filesToCleanUp.add("/tmp/" + certId + "_certificate.pdf");

        assertThrows(RuntimeException.class, () -> invokeDownload(certId));
    }

    @Test
    void download_pdfGenerationFails_throwsFileNotFoundRuntimeException() throws Throwable {
        ObjectMapper realMapper = new ObjectMapper();
        Map<String, Object> printUriResult = new HashMap<>();
        printUriResult.put("printUri", "<svg>certificate</svg>");
        Map<String, Object> registryBody = new HashMap<>();
        registryBody.put("result", printUriResult);
        JsonNode registryJson = realMapper.convertValue(registryBody, JsonNode.class);
        when(restTemplate.exchange(anyString(), eq(HttpMethod.GET), any(), eq(JsonNode.class)))
                .thenReturn(new ResponseEntity<>(registryJson, HttpStatus.OK));

        // PDF generation fails (non-OK), so no file is ever written -> "File Not found" branch.
        when(restTemplate.exchange(anyString(), eq(HttpMethod.POST), any(), eq(byte[].class)))
                .thenReturn(new ResponseEntity<>(HttpStatus.BAD_GATEWAY));

        String certId = "cert-pdf-fail-" + System.nanoTime();
        String outputPath = "/tmp/" + certId + "_certificate.pdf";
        new File(outputPath).delete();
        filesToCleanUp.add(outputPath);

        assertThrows(RuntimeException.class, () -> invokeDownload(certId));
    }

    @Test
    void download_fullSuccess_uploadsFileAndReturnsUrl() throws Throwable {
        ObjectMapper realMapper = new ObjectMapper();
        Map<String, Object> printUriResult = new HashMap<>();
        printUriResult.put("printUri", "<svg>certificate</svg>");
        Map<String, Object> registryBody = new HashMap<>();
        registryBody.put("result", printUriResult);
        JsonNode registryJson = realMapper.convertValue(registryBody, JsonNode.class);
        when(restTemplate.exchange(anyString(), eq(HttpMethod.GET), any(), eq(JsonNode.class)))
                .thenReturn(new ResponseEntity<>(registryJson, HttpStatus.OK));

        when(restTemplate.exchange(anyString(), eq(HttpMethod.POST), any(), eq(byte[].class)))
                .thenReturn(new ResponseEntity<>("pdf-bytes".getBytes(), HttpStatus.OK));

        String certId = "cert-dl-success-" + System.nanoTime();
        String expectedUrl = "http://cdn/" + certId + ".pdf";
        SBApiResponse uploadResponse = new SBApiResponse();
        uploadResponse.getResult().put(Constants.URL, expectedUrl);
        when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(uploadResponse);

        filesToCleanUp.add("/tmp/" + certId + "_certificate.pdf");

        Object result = invokeDownload(certId);

        assertEquals(expectedUrl, result);
    }
}
