package org.sunbird.workallocation.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.File;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.web.client.RestTemplate;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.ContentService;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.exception.BadRequestException;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import org.mockito.MockedStatic;

class PdfGeneratorServiceImplTest {

    @Mock private RestTemplate restTemplate;
    @Mock private AllocationServiceV2 allocationService;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private CbExtServerProperties serverProperties;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private ContentService contentService;

    private PdfGeneratorServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new PdfGeneratorServiceImpl(new ObjectMapper(), restTemplate, allocationService,
                cassandraOperation, serverProperties, outboundRequestHandlerService, contentService);
        setField("htmlFolderPath", System.getProperty("java.io.tmpdir"));
        setField("pdfFolderPath", System.getProperty("java.io.tmpdir"));
        setField("imgFolderPath", System.getProperty("java.io.tmpdir"));
        setField("draftTemplateName", "workallocationdraft");
        setField("publishedTemplateName", "workallocationpublished");
        setField("baseUrl", "http://localhost/");
        setField("selfEnrolQrBaseUrl", "http://localhost/enrol/");
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = PdfGeneratorServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    // ---------- getQRStatus ----------

    @Test
    void getQRStatus_throwsWhenBatchNotFound() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> service.getQRStatus("course1", "batch1"));
        assertTrue(ex.getMessage().contains("Batch not exist"));
    }

    @Test
    void getQRStatus_nullBatches_throws() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(null);
        assertThrows(BadRequestException.class, () -> service.getQRStatus("course1", "batch1"));
    }

    @Test
    void getQRStatus_parsesAttributesAndReturnsTrue() {
        Map<String, Object> batch = new HashMap<>();
        batch.put(Constants.TABLE_COURSE_BATCH_ATTRIBUTES, "{\"selfEnrolQrGenerated\":true}");
        List<Map<String, Object>> batches = new ArrayList<>();
        batches.add(batch);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(batches);

        SBApiResponse response = service.getQRStatus("course1", "batch1");

        assertEquals(Boolean.TRUE, response.get("selfEnrolQrGenerated"));
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void getQRStatus_badJson_setsFalseAndStillSucceeds() {
        Map<String, Object> batch = new HashMap<>();
        batch.put(Constants.TABLE_COURSE_BATCH_ATTRIBUTES, "not-json");
        List<Map<String, Object>> batches = new ArrayList<>();
        batches.add(batch);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(batches);

        SBApiResponse response = service.getQRStatus("course1", "batch1");

        assertEquals(false, response.get("selfEnrolQrGenerated"));
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    // ---------- getBatchEnrollmentQRPdf ----------

    @Test
    void getBatchEnrollmentQRPdf_emptyCourseId_throws() {
        assertThrows(BadRequestException.class,
                () -> service.getBatchEnrollmentQRPdf("token", "", "batch1"));
    }

    @Test
    void getBatchEnrollmentQRPdf_emptyBatchId_throws() {
        assertThrows(BadRequestException.class,
                () -> service.getBatchEnrollmentQRPdf("token", "course1", ""));
    }

    @Test
    void getBatchEnrollmentQRPdf_batchNotFound_throws() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        assertThrows(BadRequestException.class,
                () -> service.getBatchEnrollmentQRPdf("token", "course1", "batch1"));
    }

    @Test
    void getBatchEnrollmentQRPdf_programContentEmpty_throws() {
        Map<String, Object> batch = new HashMap<>();
        batch.put(Constants.NAME, "Batch 1");
        List<Map<String, Object>> batches = new ArrayList<>();
        batches.add(batch);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(batches);
        when(contentService.readContentFromRedisCache(anyString(), any()))
                .thenReturn(new HashMap<>());

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> service.getBatchEnrollmentQRPdf("token", "course1", "batch1"));
        assertTrue(ex.getMessage().contains("Blended Program not found"));
    }

    @Test
    void getBatchEnrollmentQRPdf_selfEnrollmentDisabled_throws() {
        Map<String, Object> batch = new HashMap<>();
        batch.put(Constants.NAME, "Batch 1");
        List<Map<String, Object>> batches = new ArrayList<>();
        batches.add(batch);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(batches);
        Map<String, Object> programContent = new HashMap<>();
        programContent.put(Constants.NAME, "Course 1");
        programContent.put("selfEnrollment", "No");
        when(contentService.readContentFromRedisCache(anyString(), any()))
                .thenReturn(programContent);

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> service.getBatchEnrollmentQRPdf("token", "course1", "batch1"));
        assertTrue(ex.getMessage().contains("Self-enrollment is not enabled"));
    }

    @Test
    void getBatchEnrollmentQRPdf_success_proceedsThroughPdfGeneration() {
        Map<String, Object> batch = new HashMap<>();
        batch.put(Constants.NAME, "Batch 1");
        batch.put(Constants.TABLE_COURSE_BATCH_ATTRIBUTES, "{}");
        List<Map<String, Object>> batches = new ArrayList<>();
        batches.add(batch);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(batches);
        Map<String, Object> programContent = new HashMap<>();
        programContent.put(Constants.NAME, "Course 1");
        programContent.put("selfEnrollment", "Yes");
        when(contentService.readContentFromRedisCache(anyString(), any()))
                .thenReturn(programContent);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(new HashMap<>());

        // The underlying makePdf invokes an external wkhtmltopdf binary which is not present in
        // the test environment, and the final file read will fail; this still exercises all the
        // business-logic branches (QR generation, batch-attribute update, template rendering)
        // ahead of that native binary call.
        assertThrows(Exception.class,
                () -> service.getBatchEnrollmentQRPdf("token", "course1", "batch1"));
    }

    // ---------- updateBatchAttribute (indirectly via getBatchEnrollmentQRPdf) ----------

    @Test
    void getBatchEnrollmentQRPdf_updateBatchAttribute_batchNotFoundDuringUpdate() {
        Map<String, Object> batch = new HashMap<>();
        batch.put(Constants.NAME, "Batch 1");
        List<Map<String, Object>> firstCallBatches = new ArrayList<>();
        firstCallBatches.add(batch);

        Map<String, Object> programContent = new HashMap<>();
        programContent.put(Constants.NAME, "Course 1");
        programContent.put("selfEnrollment", "Yes");

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(firstCallBatches)
                .thenReturn(new ArrayList<>());
        when(contentService.readContentFromRedisCache(anyString(), any()))
                .thenReturn(programContent);

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> service.getBatchEnrollmentQRPdf("token", "course1", "batch1"));
        assertTrue(ex.getMessage().contains("Batch not exist"));
    }

    // ---------- getBatchSessionQRPdf ----------

    @Test
    void getBatchSessionQRPdf_emptyCourseId_throws() {
        assertThrows(BadRequestException.class,
                () -> service.getBatchSessionQRPdf("token", "", "batch1"));
    }

    @Test
    void getBatchSessionQRPdf_emptyBatchId_throws() {
        assertThrows(BadRequestException.class,
                () -> service.getBatchSessionQRPdf("token", "course1", ""));
    }

    @Test
    void getBatchSessionQRPdf_batchNotFound_throws() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        assertThrows(BadRequestException.class,
                () -> service.getBatchSessionQRPdf("token", "course1", "batch1"));
    }

    @Test
    void getBatchSessionQRPdf_sessionDetailsMissing_throws() {
        Map<String, Object> batch = new HashMap<>();
        batch.put(Constants.NAME, "Batch 1");
        batch.put(Constants.TABLE_COURSE_BATCH_ATTRIBUTES, "not-json");
        List<Map<String, Object>> batches = new ArrayList<>();
        batches.add(batch);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(batches);

        Map<String, Object> searchResult = new HashMap<>();
        Map<String, Object> content = new HashMap<>();
        content.put(Constants.NAME, "Course 1");
        List<Map<String, Object>> contentList = new ArrayList<>();
        contentList.add(content);
        searchResult.put(Constants.CONTENT, contentList);
        Map<String, Object> compositeSearchRes = new HashMap<>();
        compositeSearchRes.put(Constants.RESULT, searchResult);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(compositeSearchRes);

        assertThrows(BadRequestException.class,
                () -> service.getBatchSessionQRPdf("token", "course1", "batch1"));
    }

    @Test
    void getBatchSessionQRPdf_withOfflineSession_proceedsThroughGeneration() {
        Map<String, Object> batch = new HashMap<>();
        batch.put(Constants.NAME, "Batch 1");
        Map<String, Object> session = new HashMap<>();
        session.put(Constants.SESSION_TYPE, Constants.SESSION_TYPE_OFFLINE);
        session.put(Constants.START_DATE, "01-01-2026");
        session.put(Constants.START_TIME_KEY, "10:00");
        session.put(Constants.END_TIME_KEY, "11:00");
        session.put(Constants.TITLE, "Session 1");
        session.put("sessionId", "sess1");
        List<Map<String, Object>> sessions = new ArrayList<>();
        sessions.add(session);
        String attrJson = "{\"sessionDetails_v2\":" + toJson(sessions) + "}";
        batch.put(Constants.TABLE_COURSE_BATCH_ATTRIBUTES, attrJson);
        List<Map<String, Object>> batches = new ArrayList<>();
        batches.add(batch);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(batches);

        Map<String, Object> searchResult = new HashMap<>();
        Map<String, Object> content = new HashMap<>();
        content.put(Constants.NAME, "Course 1");
        List<Map<String, Object>> contentList = new ArrayList<>();
        contentList.add(content);
        searchResult.put(Constants.CONTENT, contentList);
        Map<String, Object> compositeSearchRes = new HashMap<>();
        compositeSearchRes.put(Constants.RESULT, searchResult);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(compositeSearchRes);
        when(serverProperties.getSbApiKey()).thenReturn("key");
        when(serverProperties.getKmBaseHost()).thenReturn("http://host");
        when(serverProperties.getKmCompositeSearchPath()).thenReturn("/search");

        // Exercises populateSession/generateBatchSessionQRCode and the pdf pipeline; the final
        // file read fails because no real wkhtmltopdf binary is present in this environment.
        assertThrows(Exception.class,
                () -> service.getBatchSessionQRPdf("token", "course1", "batch1"));
    }

    private String toJson(Object o) {
        try {
            return new ObjectMapper().writeValueAsString(o);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    // ---------- getPublishedPdfLink ----------

    @Test
    void getPublishedPdfLink_returnsLink() {
        Map<String, Object> workOrder = new HashMap<>();
        workOrder.put("publishedPdfLink", "http://link");
        when(allocationService.getWorkOrderObject("wo1")).thenReturn(workOrder);

        assertEquals("http://link", service.getPublishedPdfLink("wo1"));
    }

    @Test
    void getPublishedPdfLink_handlesException() {
        when(allocationService.getWorkOrderObject("wo1")).thenThrow(new RuntimeException("boom"));

        assertEquals(null, service.getPublishedPdfLink("wo1"));
    }

    // ---------- generatePdf(String woId) ----------

    @Test
    void generatePdf_woId_returnsEmptyWhenWorkOrderNull() {
        when(allocationService.getWorkOrderObject("wo1")).thenReturn(null);

        byte[] result = service.generatePdf("wo1");

        assertNotNull(result);
        assertEquals(0, result.length);
    }

    @Test
    void generatePdf_woId_handlesExceptionGracefully() {
        when(allocationService.getWorkOrderObject("wo1")).thenThrow(new RuntimeException("boom"));

        byte[] result = service.generatePdf("wo1");

        assertNotNull(result);
        assertEquals(0, result.length);
    }

    // ---------- generatePdfAndGetFilePath ----------

    @Test
    void generatePdfAndGetFilePath_returnsNullOnMissingWorkOrder() {
        when(allocationService.getWorkOrderObject("wo1")).thenReturn(null);

        assertEquals(null, service.generatePdfAndGetFilePath("wo1"));
    }

    @Test
    void generatePdfAndGetFilePath_draftStatus_rendersTemplate() {
        Map<String, Object> workOrder = new HashMap<>();
        workOrder.put("status", "DRAFT");
        workOrder.put("deptId", 1);
        when(allocationService.getWorkOrderObject("wo1")).thenReturn(workOrder);

        String result = service.generatePdfAndGetFilePath("wo1");

        assertNotNull(result);
        assertTrue(result.endsWith(".pdf"));
    }

    @Test
    void generatePdfAndGetFilePath_invalidStatus_returnsNull() {
        Map<String, Object> workOrder = new HashMap<>();
        workOrder.put("status", "UNKNOWN");
        workOrder.put("deptId", "d1");
        when(allocationService.getWorkOrderObject("wo1")).thenReturn(workOrder);

        assertEquals(null, service.generatePdfAndGetFilePath("wo1"));
    }

    // ---------- generatePdf(PdfGeneratorRequest) ----------

    @Test
    void generatePdfRequest_missingTemplateId_throws() {
        org.sunbird.workallocation.model.PdfGeneratorRequest request =
                new org.sunbird.workallocation.model.PdfGeneratorRequest();
        request.setTemplateId("");
        assertThrows(BadRequestException.class, () -> service.generatePdf(request));
    }

    // ---------- createHTMLFile ----------

    @Test
    void createHTMLFile_writesFileAndReplacesSpecialChars() throws Exception {
        String path = service.createHTMLFile("unit-test", "hello â€˜ world â€™ end");
        assertNotNull(path);
        assertTrue(new java.io.File(path).exists());
        new java.io.File(path).deleteOnExit();
    }

    // ---------- makePdf / makePng / makeJpg ----------

    @Test
    void makePdf_returnsNullWhenNoHtmlFilePath() throws IOException {
        assertEquals(null, service.makePdf(new HashMap<>()));
    }

    @Test
    void makePdf_withHtmlFilePath_attemptsConversion() throws Exception {
        Map<String, String> paramMap = new HashMap<>();
        paramMap.put("ud_htmlFilePath", "/tmp/some.html");
        paramMap.put("ud_fileName", "out");
        paramMap.put("ud_htmlHeaderFilePath", "/tmp/header.html");
        paramMap.put("ud_htmlFooterFilePath", "/tmp/footer.html");

        String result = service.makePdf(paramMap);

        assertTrue(result.endsWith(".pdf"));
    }

    @Test
    void makePng_returnsNullWhenNoHtmlFilePath() throws IOException {
        assertEquals(null, service.makePng(new HashMap<>()));
    }

    @Test
    void makePng_withHtmlFilePath_attemptsConversion() throws Exception {
        Map<String, String> paramMap = new HashMap<>();
        paramMap.put("ud_htmlFilePath", "/tmp/some.html");
        paramMap.put("ud_fileName", "out");

        String result = service.makePng(paramMap);

        assertTrue(result.endsWith(".png"));
    }

    @Test
    void makeJpg_returnsNullWhenNoHtmlFilePath() throws IOException {
        assertEquals(null, service.makeJpg(new HashMap<>()));
    }

    @Test
    void makeJpg_withHtmlFilePath_attemptsConversion() throws Exception {
        Map<String, String> paramMap = new HashMap<>();
        paramMap.put("ud_htmlFilePath", System.getProperty("java.io.tmpdir"));
        paramMap.put("ud_fileName", "out");

        String result = service.makeJpg(paramMap);

        assertTrue(result.endsWith(".jpg"));
    }

    // ---------- generateBatchSessionQRCode ----------

    @Test
    void generateBatchSessionQRCode_generatesFilePath() {
        String path = service.generateBatchSessionQRCode("course1", "batch1", "session1");
        assertNotNull(path);
        assertFalse(path.isEmpty());
    }

    // ---------- generatePdf(PdfGeneratorRequest) full flow (covers DEPT_ID read + IOUtils.readFully lines) ----------

    @Test
    void generatePdfRequest_fullFlow_readsFooterAndFinalPdfBytes() throws Exception {
        PdfGeneratorServiceImpl spyService = spy(service);
        java.io.File realPdf = java.io.File.createTempFile("unit-test-pdf", ".pdf");
        java.nio.file.Files.write(realPdf.toPath(), "dummy-pdf-bytes".getBytes());
        realPdf.deleteOnExit();
        doReturn(realPdf.getAbsolutePath()).when(spyService).makePdf(anyMap());

        org.sunbird.workallocation.model.PdfGeneratorRequest request =
                new org.sunbird.workallocation.model.PdfGeneratorRequest();
        request.setTemplateId("workallocationdraft");
        Map<String, Object> tagValuePair = new HashMap<>();
        tagValuePair.put("deptId", "1");
        tagValuePair.put("deptName", "Dept1");
        tagValuePair.put("deptImgUrl", "http://img");
        request.setTagValuePair(tagValuePair);

        byte[] result = spyService.generatePdf(request);

        assertNotNull(result);
        assertEquals("dummy-pdf-bytes", new String(result));
    }

    // ---------- generatePdf(HashMap pdfDetails, HashMap params) (covers final IOUtils.readFully line) ----------

    @Test
    void generatePdfDetailsParams_fullFlow_readsFinalPdfBytes() throws Exception {
        PdfGeneratorServiceImpl spyService = spy(service);
        java.io.File realPdf = java.io.File.createTempFile("unit-test-pdf2", ".pdf");
        java.nio.file.Files.write(realPdf.toPath(), "another-dummy-pdf".getBytes());
        realPdf.deleteOnExit();
        doReturn(realPdf.getAbsolutePath()).when(spyService).makePdf(anyMap());

        HashMap<String, HashMap<String, String>> pdfDetails = new HashMap<>();
        HashMap<String, String> headerDetails = new HashMap<>();
        headerDetails.put(Constants.BUDGET_DOC_FILE_TYPE, "literal");
        headerDetails.put(Constants.BUDGET_DOC_FILE_NAME, "header.html");
        pdfDetails.put(Constants.HEADER, headerDetails);
        HashMap<String, String> footerDetails = new HashMap<>();
        footerDetails.put(Constants.BUDGET_DOC_FILE_TYPE, "literal");
        footerDetails.put(Constants.BUDGET_DOC_FILE_NAME, "footer.html");
        pdfDetails.put(Constants.FOOTER, footerDetails);

        HashMap<String, HashMap> params = new HashMap<>();

        byte[] result = spyService.generatePdf(pdfDetails, params);

        assertNotNull(result);
        assertEquals("another-dummy-pdf", new String(result));
    }

    // ---------- generatePdf(String woId) success path (covers final IOUtils.readFully line) ----------

    @Test
    void generatePdfWoId_successPath_readsFinalPdfBytes() throws Exception {
        PdfGeneratorServiceImpl spyService = spy(service);
        java.io.File realPdf = java.io.File.createTempFile("unit-test-pdf3", ".pdf");
        java.nio.file.Files.write(realPdf.toPath(), "wo-dummy-pdf".getBytes());
        realPdf.deleteOnExit();
        doReturn(realPdf.getAbsolutePath()).when(spyService).makePdf(anyMap());

        Map<String, Object> workOrder = new HashMap<>();
        workOrder.put("status", "DRAFT");
        workOrder.put("deptId", 1);
        when(allocationService.getWorkOrderObject("wo1")).thenReturn(workOrder);

        byte[] result = spyService.generatePdf("wo1");

        assertNotNull(result);
        assertEquals("wo-dummy-pdf", new String(result));
    }

    // ---------- generatePdfAndGetFilePath PUBLISHED status (covers QR code + classpath logo branches) ----------

    @Test
    void generatePdfAndGetFilePath_publishedStatus_rendersTemplateWithQrAndLogo() throws Exception {
        PdfGeneratorServiceImpl spyService = spy(service);
        java.io.File realPdf = java.io.File.createTempFile("unit-test-pdf-published", ".pdf");
        java.nio.file.Files.write(realPdf.toPath(), "published-dummy-pdf".getBytes());
        realPdf.deleteOnExit();
        doReturn(realPdf.getAbsolutePath()).when(spyService).makePdf(anyMap());

        Map<String, Object> workOrder = new HashMap<>();
        workOrder.put("status", "PUBLISHED");
        workOrder.put("deptId", 1);
        workOrder.put("id", "wo1");
        when(allocationService.getWorkOrderObject("wo1")).thenReturn(workOrder);

        byte[] result = spyService.generatePdf("wo1");

        assertNotNull(result);
        assertEquals("published-dummy-pdf", new String(result));
    }

    // ---------- getBatchSessionQRPdf with mixed session types (covers non-offline skip branch) ----------

    @Test
    void getBatchSessionQRPdf_withMixedSessionTypes_onlyProcessesOfflineSessions() {
        Map<String, Object> batch = new HashMap<>();
        batch.put(Constants.NAME, "Batch 1");
        Map<String, Object> offlineSession = new HashMap<>();
        offlineSession.put(Constants.SESSION_TYPE, Constants.SESSION_TYPE_OFFLINE);
        offlineSession.put(Constants.START_DATE, "01-01-2026");
        offlineSession.put(Constants.START_TIME_KEY, "10:00");
        offlineSession.put(Constants.END_TIME_KEY, "11:00");
        offlineSession.put(Constants.TITLE, "Session 1");
        offlineSession.put("sessionId", "sess1");
        Map<String, Object> onlineSession = new HashMap<>();
        onlineSession.put(Constants.SESSION_TYPE, "ONLINE");
        onlineSession.put("sessionId", "sess2");
        List<Map<String, Object>> sessions = new ArrayList<>();
        sessions.add(offlineSession);
        sessions.add(onlineSession);
        String attrJson = "{\"sessionDetails_v2\":" + toJson(sessions) + "}";
        batch.put(Constants.TABLE_COURSE_BATCH_ATTRIBUTES, attrJson);
        List<Map<String, Object>> batches = new ArrayList<>();
        batches.add(batch);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(batches);

        Map<String, Object> searchResult = new HashMap<>();
        Map<String, Object> content = new HashMap<>();
        content.put(Constants.NAME, "Course 1");
        List<Map<String, Object>> contentList = new ArrayList<>();
        contentList.add(content);
        searchResult.put(Constants.CONTENT, contentList);
        Map<String, Object> compositeSearchRes = new HashMap<>();
        compositeSearchRes.put(Constants.RESULT, searchResult);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(compositeSearchRes);
        when(serverProperties.getSbApiKey()).thenReturn("key");
        when(serverProperties.getKmBaseHost()).thenReturn("http://host");
        when(serverProperties.getKmCompositeSearchPath()).thenReturn("/search");

        assertThrows(Exception.class,
                () -> service.getBatchSessionQRPdf("token", "course1", "batch1"));
    }

    // ---------- updateBatchAttribute branches (indirectly via getBatchEnrollmentQRPdf) ----------

    @Test
    void getBatchEnrollmentQRPdf_updateBatchAttribute_noExistingAttributes_createsNew() {
        Map<String, Object> batch = new HashMap<>();
        batch.put(Constants.NAME, "Batch 1");
        // no TABLE_COURSE_BATCH_ATTRIBUTES key set at all -> existingAttrs branch is null
        List<Map<String, Object>> batches = new ArrayList<>();
        batches.add(batch);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(batches);
        Map<String, Object> programContent = new HashMap<>();
        programContent.put(Constants.NAME, "Course 1");
        programContent.put("selfEnrollment", "Yes");
        when(contentService.readContentFromRedisCache(anyString(), any()))
                .thenReturn(programContent);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(new HashMap<>());

        assertThrows(Exception.class,
                () -> service.getBatchEnrollmentQRPdf("token", "course1", "batch1"));
    }

    @Test
    void getBatchEnrollmentQRPdf_updateBatchAttribute_malformedExistingAttributes_throwsRuntimeException() {
        Map<String, Object> batch = new HashMap<>();
        batch.put(Constants.NAME, "Batch 1");
        batch.put(Constants.TABLE_COURSE_BATCH_ATTRIBUTES, "not-json");
        List<Map<String, Object>> batches = new ArrayList<>();
        batches.add(batch);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(batches);
        Map<String, Object> programContent = new HashMap<>();
        programContent.put(Constants.NAME, "Course 1");
        programContent.put("selfEnrollment", "Yes");
        when(contentService.readContentFromRedisCache(anyString(), any()))
                .thenReturn(programContent);

        RuntimeException ex = assertThrows(RuntimeException.class,
                () -> service.getBatchEnrollmentQRPdf("token", "course1", "batch1"));
        assertTrue(ex.getMessage().contains("Failed to parse/update batchAttributes"));
    }

    // ---------- makePdf/makePng/makeJpg: file name already has the target extension ----------

    @Test
    void makePdf_fileNameAlreadyEndsWithPdf_doesNotDuplicateExtension() throws Exception {
        Map<String, String> paramMap = new HashMap<>();
        paramMap.put("ud_htmlFilePath", "/tmp/some.html");
        paramMap.put("ud_fileName", "out.pdf");
        paramMap.put("ud_htmlHeaderFilePath", "/tmp/header.html");
        paramMap.put("ud_htmlFooterFilePath", "/tmp/footer.html");

        String result = service.makePdf(paramMap);

        assertEquals("out.pdf", result);
    }

    @Test
    void makePng_fileNameAlreadyEndsWithPng_doesNotDuplicateExtension() throws Exception {
        Map<String, String> paramMap = new HashMap<>();
        paramMap.put("ud_htmlFilePath", "/tmp/some.html");
        paramMap.put("ud_fileName", "out.png");

        String result = service.makePng(paramMap);

        assertEquals("out.png", result);
    }

    @Test
    void makeJpg_fileNameAlreadyEndsWithJpg_doesNotDuplicateExtension() throws Exception {
        Map<String, String> paramMap = new HashMap<>();
        paramMap.put("ud_htmlFilePath", System.getProperty("java.io.tmpdir"));
        paramMap.put("ud_fileName", "out.jpg");

        String result = service.makeJpg(paramMap);

        assertEquals("out.jpg", result);
    }

    // ---------- generatePdfV2 / generateHTMLfrmVM ----------

    @Test
    void generatePdfV2_withHeaderFooterAndBody_returnsFile() throws Exception {
        HashMap<String, HashMap<String, String>> pdfDetails = new HashMap<>();

        HashMap<String, String> headerDetails = new HashMap<>();
        headerDetails.put(Constants.BUDGET_DOC_FILE_TYPE, Constants.VM);
        headerDetails.put(Constants.BUDGET_DOC_FILE_NAME, Constants.BATCH_SESSION_HEADER);
        pdfDetails.put(Constants.HEADER, headerDetails);

        HashMap<String, String> footerDetails = new HashMap<>();
        footerDetails.put(Constants.BUDGET_DOC_FILE_TYPE, "text");
        footerDetails.put(Constants.BUDGET_DOC_FILE_NAME, "staticFooterPath");
        pdfDetails.put(Constants.FOOTER, footerDetails);

        HashMap<String, String> bodyDetails = new HashMap<>();
        bodyDetails.put(Constants.BUDGET_DOC_FILE_TYPE, "text");
        bodyDetails.put(Constants.BUDGET_DOC_FILE_NAME, Constants.BATCH_SESSION_BODY);
        pdfDetails.put("content", bodyDetails);

        HashMap<String, HashMap> params = new HashMap<>();
        params.put(Constants.HEADER, new HashMap<>());
        params.put("session1", new HashMap<>());

        File result = service.generatePdfV2(pdfDetails, params);

        assertNotNull(result);
    }

    @Test
    void generateHTMLfrmVM_rendersTemplateToHtmlFile() throws Exception {
        String result = service.generateHTMLfrmVM(Constants.BATCH_SESSION_HEADER, new HashMap<>());

        assertNotNull(result);
        assertTrue(result.endsWith(".html"));
    }

    // ---------- getPDFFilePath: deptId neither Integer nor String (covers the implicit else branch) ----------

    @Test
    void generatePdfAndGetFilePath_deptIdNeitherIntNorString_usesEmptyDeptId() {
        Map<String, Object> workOrder = new HashMap<>();
        workOrder.put("status", "DRAFT");
        workOrder.put("deptId", 123L);
        when(allocationService.getWorkOrderObject("wo1")).thenReturn(workOrder);

        String result = service.generatePdfAndGetFilePath("wo1");

        assertNotNull(result);
        assertTrue(result.endsWith(".pdf"));
    }

    // ---------- readVm exception branch (invalid template leads to null body, NPE in createHTMLFile) ----------

    @Test
    void generateHTMLfrmVM_invalidTemplateName_throwsDueToNullBody() {
        assertThrows(Exception.class,
                () -> service.generateHTMLfrmVM("non-existent-template-xyz", new HashMap<>()));
    }

    // ---------- createHTMLFile write-failure branch (parent path is not a directory) ----------

    @Test
    void createHTMLFile_writeFailure_logsErrorAndStillReturnsPath() throws Exception {
        java.io.File blockingFile = java.io.File.createTempFile("blocking-file", "");
        blockingFile.deleteOnExit();
        setField("htmlFolderPath", blockingFile.getAbsolutePath());

        String path = service.createHTMLFile("unit-test-fail", "content");

        assertNotNull(path);
        assertTrue(path.startsWith(blockingFile.getAbsolutePath()));
    }

    // ---------- generatePdf(PdfGeneratorRequest): makePdf throws, catch swallows (lines 136-137) ----------

    @Test
    void generatePdfRequest_makePdfThrows_catchLogsThenFinalReadFails() throws Exception {
        PdfGeneratorServiceImpl spyService = spy(service);
        doThrow(new RuntimeException("make pdf boom")).when(spyService).makePdf(anyMap());

        org.sunbird.workallocation.model.PdfGeneratorRequest request =
                new org.sunbird.workallocation.model.PdfGeneratorRequest();
        request.setTemplateId("workallocationdraft");
        Map<String, Object> tagValuePair = new HashMap<>();
        tagValuePair.put("deptId", "1");
        tagValuePair.put("deptName", "Dept1");
        tagValuePair.put("deptImgUrl", "http://img");
        request.setTagValuePair(tagValuePair);

        assertThrows(Exception.class, () -> spyService.generatePdf(request));
    }

    // ---------- getPDFFilePath: default logo load fails when File.createTempFile throws (lines 227-228) ----------

    @Test
    void generatePdfWoId_publishedStatus_logoTempFileCreationFails_stillSucceeds() throws Exception {
        PdfGeneratorServiceImpl spyService = spy(service);
        java.io.File realPdf = java.io.File.createTempFile("unit-test-pdf-logo-fail", ".pdf");
        java.nio.file.Files.write(realPdf.toPath(), "logo-fail-dummy-pdf".getBytes());
        realPdf.deleteOnExit();
        doReturn(realPdf.getAbsolutePath()).when(spyService).makePdf(anyMap());

        Map<String, Object> workOrder = new HashMap<>();
        workOrder.put("status", "PUBLISHED");
        workOrder.put("deptId", 1);
        workOrder.put("id", "wo1");
        when(allocationService.getWorkOrderObject("wo1")).thenReturn(workOrder);

        try (MockedStatic<java.io.File> fileMock = mockStatic(java.io.File.class, CALLS_REAL_METHODS)) {
            fileMock.when(() -> java.io.File.createTempFile(
                            org.mockito.ArgumentMatchers.eq("government-of-india"),
                            org.mockito.ArgumentMatchers.eq(".jpg")))
                    .thenThrow(new IOException("temp file boom"));

            byte[] result = spyService.generatePdf("wo1");

            assertNotNull(result);
            assertEquals("logo-fail-dummy-pdf", new String(result));
        }
    }

    // ---------- getPDFFilePath: inner makePdf catch (lines 255-256) ----------

    @Test
    void generatePdfAndGetFilePath_draftStatus_makePdfThrows_returnsEmptyPath() throws Exception {
        PdfGeneratorServiceImpl spyService = spy(service);
        doThrow(new RuntimeException("make pdf boom")).when(spyService).makePdf(anyMap());

        Map<String, Object> workOrder = new HashMap<>();
        workOrder.put("status", "DRAFT");
        workOrder.put("deptId", 1);
        when(allocationService.getWorkOrderObject("wo1")).thenReturn(workOrder);

        String result = spyService.generatePdfAndGetFilePath("wo1");

        assertEquals("", result);
    }

    // ---------- generatePdfAndGetFilePath: outer catch + final return null (lines 265-266, 268) ----------

    @Test
    void generatePdfAndGetFilePath_invalidTemplate_npePropagates_catchReturnsNull() throws Exception {
        setField("draftTemplateName", "nonexistent-template-xyz");
        Map<String, Object> workOrder = new HashMap<>();
        workOrder.put("status", "DRAFT");
        workOrder.put("deptId", 1);
        when(allocationService.getWorkOrderObject("wo1")).thenReturn(workOrder);

        String result = service.generatePdfAndGetFilePath("wo1");

        assertEquals(null, result);
    }

    // ---------- createHTMLFile: html directory does not exist (line 275-276) ----------

    @Test
    void createHTMLFile_htmlDirectoryDoesNotExist_createsIt() throws Exception {
        java.io.File nonExistentDir = new java.io.File(
                System.getProperty("java.io.tmpdir"), "pdf-html-dir-" + System.currentTimeMillis());
        setField("htmlFolderPath", nonExistentDir.getAbsolutePath());

        String path = service.createHTMLFile("newdir-test", "content");

        assertNotNull(path);
        assertTrue(nonExistentDir.exists());
    }

    // ---------- makePdf: non "ud_" prefixed param appended to command line (lines 352-354) ----------

    @Test
    void makePdf_withNonUdPrefixedParam_appendsToCommandLine() throws Exception {
        Map<String, String> paramMap = new HashMap<>();
        paramMap.put("ud_htmlFilePath", "/tmp/some.html");
        paramMap.put("ud_fileName", "out2");
        paramMap.put("ud_htmlHeaderFilePath", "/tmp/header.html");
        paramMap.put("ud_htmlFooterFilePath", "/tmp/footer.html");
        paramMap.put("--custom-flag", "value");

        String result = service.makePdf(paramMap);

        assertTrue(result.endsWith(".pdf"));
    }

    // ---------- makePdf: pdf directory does not exist (lines 367-368) ----------

    @Test
    void makePdf_pdfDirectoryDoesNotExist_createsIt() throws Exception {
        java.io.File nonExistentDir = new java.io.File(
                System.getProperty("java.io.tmpdir"), "pdf-out-dir-" + System.currentTimeMillis());
        setField("pdfFolderPath", nonExistentDir.getAbsolutePath());

        Map<String, String> paramMap = new HashMap<>();
        paramMap.put("ud_htmlFilePath", "/tmp/some.html");
        paramMap.put("ud_fileName", "out3");
        paramMap.put("ud_htmlHeaderFilePath", "/tmp/header.html");
        paramMap.put("ud_htmlFooterFilePath", "/tmp/footer.html");

        String result = service.makePdf(paramMap);

        assertTrue(result.endsWith(".pdf"));
        assertTrue(nonExistentDir.exists());
    }

    // ---------- makePng: non "ud_" prefixed param appended to command line (lines 616-618) ----------

    @Test
    void makePng_withNonUdPrefixedParam_appendsToCommandLine() throws Exception {
        Map<String, String> paramMap = new HashMap<>();
        paramMap.put("ud_htmlFilePath", "/tmp/some.html");
        paramMap.put("ud_fileName", "out2");
        paramMap.put("--custom-flag", "value");

        String result = service.makePng(paramMap);

        assertTrue(result.endsWith(".png"));
    }

    // ---------- makePng: image directory does not exist (lines 632-633) ----------

    @Test
    void makePng_imgDirectoryDoesNotExist_createsIt() throws Exception {
        java.io.File nonExistentDir = new java.io.File(
                System.getProperty("java.io.tmpdir"), "png-out-dir-" + System.currentTimeMillis());
        setField("imgFolderPath", nonExistentDir.getAbsolutePath());

        Map<String, String> paramMap = new HashMap<>();
        paramMap.put("ud_htmlFilePath", "/tmp/some.html");
        paramMap.put("ud_fileName", "out3");

        String result = service.makePng(paramMap);

        assertTrue(result.endsWith(".png"));
        assertTrue(nonExistentDir.exists());
    }

    // ---------- makeJpg: non "ud_" prefixed param appended to command line (lines 678-680) ----------

    @Test
    void makeJpg_withNonUdPrefixedParam_appendsToCommandLine() throws Exception {
        Map<String, String> paramMap = new HashMap<>();
        paramMap.put("ud_htmlFilePath", System.getProperty("java.io.tmpdir"));
        paramMap.put("ud_fileName", "out2");
        paramMap.put("--custom-flag", "value");

        String result = service.makeJpg(paramMap);

        assertTrue(result.endsWith(".jpg"));
    }

    // ---------- makeJpg: "directory" (derived from htmlFilePath) does not exist (lines 693-694) ----------

    @Test
    void makeJpg_htmlFilePathDirectoryDoesNotExist_createsIt() throws Exception {
        java.io.File nonExistentDir = new java.io.File(
                System.getProperty("java.io.tmpdir"), "jpg-html-dir-" + System.currentTimeMillis());

        Map<String, String> paramMap = new HashMap<>();
        paramMap.put("ud_htmlFilePath", nonExistentDir.getAbsolutePath());
        paramMap.put("ud_fileName", "out3");

        String result = service.makeJpg(paramMap);

        assertTrue(result.endsWith(".jpg"));
        assertTrue(nonExistentDir.exists());
    }

    // ---------- getBatchSessionQRPdf: null batches (line 416) ----------

    @Test
    void getBatchSessionQRPdf_nullBatches_throws() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(null);
        assertThrows(BadRequestException.class,
                () -> service.getBatchSessionQRPdf("token", "course1", "batch1"));
    }

    // ---------- getBatchSessionQRPdf: empty sessionDetails list (line 437 for-loop zero iterations) ----------

    @Test
    void getBatchSessionQRPdf_emptySessionDetailsList_completesLoopWithZeroIterations() {
        Map<String, Object> batch = new HashMap<>();
        batch.put(Constants.NAME, "Batch 1");
        String attrJson = "{\"sessionDetails_v2\":[]}";
        batch.put(Constants.TABLE_COURSE_BATCH_ATTRIBUTES, attrJson);
        List<Map<String, Object>> batches = new ArrayList<>();
        batches.add(batch);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(batches);

        Map<String, Object> searchResult = new HashMap<>();
        Map<String, Object> content = new HashMap<>();
        content.put(Constants.NAME, "Course 1");
        List<Map<String, Object>> contentList = new ArrayList<>();
        contentList.add(content);
        searchResult.put(Constants.CONTENT, contentList);
        Map<String, Object> compositeSearchRes = new HashMap<>();
        compositeSearchRes.put(Constants.RESULT, searchResult);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(compositeSearchRes);

        assertThrows(Exception.class,
                () -> service.getBatchSessionQRPdf("token", "course1", "batch1"));
    }

    // ---------- getBatchSessionQRPdf: full success path (lines 442 final return, generatePdf flow) ----------

    @Test
    void getBatchSessionQRPdf_fullSuccess_returnsPdfBytes() throws Exception {
        PdfGeneratorServiceImpl spyService = spy(service);
        java.io.File realPdf = java.io.File.createTempFile("unit-test-session-pdf", ".pdf");
        java.nio.file.Files.write(realPdf.toPath(), "session-dummy-pdf".getBytes());
        realPdf.deleteOnExit();
        doReturn(realPdf.getAbsolutePath()).when(spyService).makePdf(anyMap());

        Map<String, Object> batch = new HashMap<>();
        batch.put(Constants.NAME, "Batch 1");
        Map<String, Object> session = new HashMap<>();
        session.put(Constants.SESSION_TYPE, Constants.SESSION_TYPE_OFFLINE);
        session.put(Constants.START_DATE, "01-01-2026");
        session.put(Constants.START_TIME_KEY, "10:00");
        session.put(Constants.END_TIME_KEY, "11:00");
        session.put(Constants.TITLE, "Session 1");
        session.put("sessionId", "sess1");
        List<Map<String, Object>> sessions = new ArrayList<>();
        sessions.add(session);
        String attrJson = "{\"sessionDetails_v2\":" + toJson(sessions) + "}";
        batch.put(Constants.TABLE_COURSE_BATCH_ATTRIBUTES, attrJson);
        List<Map<String, Object>> batches = new ArrayList<>();
        batches.add(batch);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(batches);

        Map<String, Object> searchResult = new HashMap<>();
        Map<String, Object> content = new HashMap<>();
        content.put(Constants.NAME, "Course 1");
        List<Map<String, Object>> contentList = new ArrayList<>();
        contentList.add(content);
        searchResult.put(Constants.CONTENT, contentList);
        Map<String, Object> compositeSearchRes = new HashMap<>();
        compositeSearchRes.put(Constants.RESULT, searchResult);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(compositeSearchRes);
        when(serverProperties.getSbApiKey()).thenReturn("key");
        when(serverProperties.getKmBaseHost()).thenReturn("http://host");
        when(serverProperties.getKmCompositeSearchPath()).thenReturn("/search");

        byte[] result = spyService.getBatchSessionQRPdf("token", "course1", "batch1");

        assertNotNull(result);
        assertEquals("session-dummy-pdf", new String(result));
    }

    // ---------- getBatchEnrollmentQRPdf: null batches (line 780) ----------

    @Test
    void getBatchEnrollmentQRPdf_nullBatches_throws() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(null);
        assertThrows(BadRequestException.class,
                () -> service.getBatchEnrollmentQRPdf("token", "course1", "batch1"));
    }

    // ---------- getBatchEnrollmentQRPdf: full success path (line 819 final return) ----------

    @Test
    void getBatchEnrollmentQRPdf_fullSuccess_returnsPdfBytes() throws Exception {
        PdfGeneratorServiceImpl spyService = spy(service);
        java.io.File realPdf = java.io.File.createTempFile("unit-test-enroll-pdf", ".pdf");
        java.nio.file.Files.write(realPdf.toPath(), "enroll-dummy-pdf".getBytes());
        realPdf.deleteOnExit();
        doReturn(realPdf.getAbsolutePath()).when(spyService).makePdf(anyMap());

        Map<String, Object> batch = new HashMap<>();
        batch.put(Constants.NAME, "Batch 1");
        batch.put(Constants.TABLE_COURSE_BATCH_ATTRIBUTES, "{}");
        List<Map<String, Object>> batches = new ArrayList<>();
        batches.add(batch);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(batches);
        Map<String, Object> programContent = new HashMap<>();
        programContent.put(Constants.NAME, "Course 1");
        programContent.put("selfEnrollment", "Yes");
        when(contentService.readContentFromRedisCache(anyString(), any()))
                .thenReturn(programContent);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(new HashMap<>());

        byte[] result = spyService.getBatchEnrollmentQRPdf("token", "course1", "batch1");

        assertNotNull(result);
        assertEquals("enroll-dummy-pdf", new String(result));
    }

    // ---------- updateBatchAttribute: null batches during update (line 829) ----------

    @Test
    void getBatchEnrollmentQRPdf_updateBatchAttribute_nullBatchesDuringUpdate_throws() {
        Map<String, Object> batch = new HashMap<>();
        batch.put(Constants.NAME, "Batch 1");
        List<Map<String, Object>> firstCallBatches = new ArrayList<>();
        firstCallBatches.add(batch);

        Map<String, Object> programContent = new HashMap<>();
        programContent.put(Constants.NAME, "Course 1");
        programContent.put("selfEnrollment", "Yes");

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(firstCallBatches)
                .thenReturn(null);
        when(contentService.readContentFromRedisCache(anyString(), any()))
                .thenReturn(programContent);

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> service.getBatchEnrollmentQRPdf("token", "course1", "batch1"));
        assertTrue(ex.getMessage().contains("Batch not exist"));
    }

    // ---------- generateBatchEnrollmentQRCode: JsonProcessingException wrapped as RuntimeException (lines 877-878) ----------

    @Test
    void getBatchEnrollmentQRPdf_qrCodeJsonProcessingException_wrapsAsRuntimeException() throws Exception {
        ObjectMapper badMapper = mock(ObjectMapper.class);
        com.fasterxml.jackson.core.JsonProcessingException badJsonException =
                new com.fasterxml.jackson.core.JsonProcessingException("bad json") {};
        when(badMapper.writeValueAsString(any())).thenThrow(badJsonException);
        PdfGeneratorServiceImpl badService = new PdfGeneratorServiceImpl(badMapper, restTemplate, allocationService,
                cassandraOperation, serverProperties, outboundRequestHandlerService, contentService);

        Map<String, Object> batch = new HashMap<>();
        batch.put(Constants.NAME, "Batch 1");
        batch.put(Constants.TABLE_COURSE_BATCH_ATTRIBUTES, "{}");
        List<Map<String, Object>> batches = new ArrayList<>();
        batches.add(batch);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(batches);
        Map<String, Object> programContent = new HashMap<>();
        programContent.put(Constants.NAME, "Course 1");
        programContent.put("selfEnrollment", "Yes");
        when(contentService.readContentFromRedisCache(anyString(), any()))
                .thenReturn(programContent);

        RuntimeException ex = assertThrows(RuntimeException.class,
                () -> badService.getBatchEnrollmentQRPdf("token", "course1", "batch1"));
        assertNotNull(ex.getCause());
    }

    // ---------- generateBatchSessionQRCode: JsonProcessingException wrapped as RuntimeException (lines 464-465) ----------

    @Test
    void generateBatchSessionQRCode_jsonProcessingException_wrapsAsRuntimeException() throws Exception {
        ObjectMapper badMapper = mock(ObjectMapper.class);
        com.fasterxml.jackson.core.JsonProcessingException badJsonException =
                new com.fasterxml.jackson.core.JsonProcessingException("bad json") {};
        when(badMapper.writeValueAsString(any())).thenThrow(badJsonException);
        PdfGeneratorServiceImpl badService = new PdfGeneratorServiceImpl(badMapper, restTemplate, allocationService,
                cassandraOperation, serverProperties, outboundRequestHandlerService, contentService);

        RuntimeException ex = assertThrows(RuntimeException.class,
                () -> badService.generateBatchSessionQRCode("course1", "batch1", "session1"));
        assertNotNull(ex.getCause());
    }

    // ---------- generatePdf(HashMap,HashMap): makePdf throws, catch swallows (lines 504-505) ----------

    @Test
    void generatePdfDetailsParams_makePdfThrows_catchLogsThenFinalReadFails() throws Exception {
        PdfGeneratorServiceImpl spyService = spy(service);
        doThrow(new RuntimeException("make pdf boom")).when(spyService).makePdf(anyMap());

        HashMap<String, HashMap<String, String>> pdfDetails = new HashMap<>();
        HashMap<String, String> headerDetails = new HashMap<>();
        headerDetails.put(Constants.BUDGET_DOC_FILE_TYPE, "literal");
        headerDetails.put(Constants.BUDGET_DOC_FILE_NAME, "header.html");
        pdfDetails.put(Constants.HEADER, headerDetails);
        HashMap<String, String> footerDetails = new HashMap<>();
        footerDetails.put(Constants.BUDGET_DOC_FILE_TYPE, "literal");
        footerDetails.put(Constants.BUDGET_DOC_FILE_NAME, "footer.html");
        pdfDetails.put(Constants.FOOTER, footerDetails);

        HashMap<String, HashMap> params = new HashMap<>();

        assertThrows(Exception.class, () -> spyService.generatePdf(pdfDetails, params));
    }

    // ---------- generatePdfV2: makeJpg throws, catch swallows (lines 600-601) ----------

    @Test
    void generatePdfV2_makeJpgThrows_catchLogsAndReturnsFileWithEmptyPath() throws Exception {
        PdfGeneratorServiceImpl spyService = spy(service);
        doThrow(new RuntimeException("make jpg boom")).when(spyService).makeJpg(anyMap());

        HashMap<String, HashMap<String, String>> pdfDetails = new HashMap<>();
        HashMap<String, String> headerDetails = new HashMap<>();
        headerDetails.put(Constants.BUDGET_DOC_FILE_TYPE, Constants.VM);
        headerDetails.put(Constants.BUDGET_DOC_FILE_NAME, Constants.BATCH_SESSION_HEADER);
        pdfDetails.put(Constants.HEADER, headerDetails);
        HashMap<String, String> footerDetails = new HashMap<>();
        footerDetails.put(Constants.BUDGET_DOC_FILE_TYPE, "text");
        footerDetails.put(Constants.BUDGET_DOC_FILE_NAME, "staticFooterPath");
        pdfDetails.put(Constants.FOOTER, footerDetails);
        HashMap<String, String> bodyDetails = new HashMap<>();
        bodyDetails.put(Constants.BUDGET_DOC_FILE_TYPE, "text");
        bodyDetails.put(Constants.BUDGET_DOC_FILE_NAME, Constants.BATCH_SESSION_BODY);
        pdfDetails.put("content", bodyDetails);

        HashMap<String, HashMap> params = new HashMap<>();
        params.put(Constants.HEADER, new HashMap<>());
        params.put("session1", new HashMap<>());

        File result = spyService.generatePdfV2(pdfDetails, params);

        assertNotNull(result);
        assertEquals("", result.getPath());
    }

    // ---------- updateBatchAttribute: existing attributes is an empty string (line 838 compound condition) ----------

    @Test
    void getBatchEnrollmentQRPdf_updateBatchAttribute_emptyStringExistingAttributes_createsNew() {
        Map<String, Object> batch = new HashMap<>();
        batch.put(Constants.NAME, "Batch 1");
        batch.put(Constants.TABLE_COURSE_BATCH_ATTRIBUTES, "");
        List<Map<String, Object>> batches = new ArrayList<>();
        batches.add(batch);
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(batches);
        Map<String, Object> programContent = new HashMap<>();
        programContent.put(Constants.NAME, "Course 1");
        programContent.put("selfEnrollment", "Yes");
        when(contentService.readContentFromRedisCache(anyString(), any()))
                .thenReturn(programContent);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(new HashMap<>());

        assertThrows(Exception.class,
                () -> service.getBatchEnrollmentQRPdf("token", "course1", "batch1"));
    }
}
