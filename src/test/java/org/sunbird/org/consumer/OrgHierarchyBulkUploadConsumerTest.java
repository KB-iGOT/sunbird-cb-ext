package org.sunbird.org.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.poi.ss.usermodel.CellType;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.org.util.FrameworkUtil;
import org.sunbird.storage.service.StorageService;

import java.io.File;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class OrgHierarchyBulkUploadConsumerTest {

    @Mock private StorageService storageService;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private CbExtServerProperties serverProperties;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandler;
    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private FrameworkUtil frameworkUtil;

    private OrgHierarchyBulkUploadConsumer consumer;
    private Class<?> termPositionClass;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        consumer = new OrgHierarchyBulkUploadConsumer(storageService, new ObjectMapper(), cassandraOperation,
                serverProperties, outboundRequestHandler, redisCacheMgr, frameworkUtil);

        when(serverProperties.getOrgHierarchyBulkUploadContainerName()).thenReturn("container");
        when(serverProperties.getCloudContainerName()).thenReturn("cloud-container");
        when(serverProperties.getOrgIdRegexPattern()).thenReturn("<(.*?)>");
        when(serverProperties.getOrgHierarchyLevelCount()).thenReturn(2);

        for (Class<?> c : OrgHierarchyBulkUploadConsumer.class.getDeclaredClasses()) {
            if (c.getSimpleName().equals("TermPosition")) {
                termPositionClass = c;
            }
        }
    }


    @SuppressWarnings("unchecked")
    private <T> T invoke(String methodName, Class<?>[] paramTypes, Object... args) throws Exception {
        Method m = OrgHierarchyBulkUploadConsumer.class.getDeclaredMethod(methodName, paramTypes);
        m.setAccessible(true);
        return (T) m.invoke(consumer, args);
    }

    private Object newTermPosition(String category, int levelIndex, Map<String, Object> term) throws Exception {
        Constructor<?> ctor = termPositionClass.getDeclaredConstructor(String.class, int.class, Map.class);
        ctor.setAccessible(true);
        return ctor.newInstance(category, levelIndex, term);
    }

    // ---------------- processOrgHierarchyBulkUploadMessage ----------------

    @Test
    void processMessage_blankValue_doesNothing() {
        ConsumerRecord<String, String> recordItem = new ConsumerRecord<>("topic", 0, 0, "key", "");
        consumer.processOrgHierarchyBulkUploadMessage(recordItem);
        verifyNoInteractions(storageService, cassandraOperation);
    }

    @Test
    void processMessage_validValue_triggersAsyncProcessing() {
        Map<String, String> payload = new HashMap<>();
        payload.put(Constants.ROOT_ORG_ID, "rootOrg1");
        payload.put(Constants.IDENTIFIER, "ident1");
        payload.put(Constants.FILE_NAME, "no-such-file-" + System.nanoTime() + ".xlsx");
        payload.put(Constants.X_AUTH_TOKEN, "token1");
        payload.put(Constants.FRAMEWORK_ID, "org1_master");

        String json = toJson(payload);
        ConsumerRecord<String, String> recordItem = new ConsumerRecord<>("topic", 0, 0, "key", json);
        consumer.processOrgHierarchyBulkUploadMessage(recordItem);

        verify(storageService, timeout(5000)).downloadFile(anyString(), anyString());
        verify(cassandraOperation, timeout(5000)).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    private String toJson(Map<String, String> map) {
        try {
            return new ObjectMapper().writeValueAsString(map);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    // ---------------- initiateOrgHierarchyBulkUploadProcess ----------------

    @Test
    void initiateProcess_invalidJson_doesNotThrowAndSkipsDownstream() {
        consumer.initiateOrgHierarchyBulkUploadProcess("{not-valid-json");
        verifyNoInteractions(cassandraOperation, storageService);
    }

    @Test
    void initiateProcess_missingRequiredFields_skipsDownstream() {
        Map<String, String> payload = new HashMap<>();
        payload.put(Constants.ROOT_ORG_ID, "rootOrg1");
        // missing identifier, fileName, token, frameworkId
        consumer.initiateOrgHierarchyBulkUploadProcess(toJson(payload));
        verifyNoInteractions(cassandraOperation, storageService);
    }

    @Test
    void initiateProcess_validMessage_updatesStatusAndDownloadsFileThenFailsGracefully() {
        Map<String, String> payload = new HashMap<>();
        payload.put(Constants.ROOT_ORG_ID, "rootOrg1");
        payload.put(Constants.IDENTIFIER, "ident1");
        payload.put(Constants.FILE_NAME, "no-such-file-" + System.nanoTime() + ".xlsx");
        payload.put(Constants.X_AUTH_TOKEN, "token1");
        payload.put(Constants.FRAMEWORK_ID, "org1_master");

        consumer.initiateOrgHierarchyBulkUploadProcess(toJson(payload));

        verify(cassandraOperation).updateRecord(anyString(), anyString(), anyMap(), anyMap());
        verify(storageService).downloadFile(anyString(), anyString());
    }

    // ---------------- updateOrgHierarchyMappingBulkUploadStatus ----------------

    @Test
    void updateStatus_withAllFields_updatesAllAttributes() {
        consumer.updateOrgHierarchyMappingBulkUploadStatus("org1", "id1", "IN-PROGRESS", 10, 5, 2);

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        Map<String, Object> fields = captor.getValue();
        assertEquals("IN-PROGRESS", fields.get(Constants.STATUS));
        assertEquals(10, fields.get(Constants.TOTAL_RECORDS));
        assertEquals(5, fields.get(Constants.SUCCESSFUL_RECORDS_COUNT));
        assertEquals(2, fields.get(Constants.FAILED_RECORDS_COUNT));
        assertNotNull(fields.get(Constants.DATE_UPDATE_ON));
    }

    @Test
    void updateStatus_withEmptyStatusAndNegativeCounts_skipsThoseFields() {
        consumer.updateOrgHierarchyMappingBulkUploadStatus("org1", "id1", "", -1, -1, -1);

        ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
        Map<String, Object> fields = captor.getValue();
        assertFalse(fields.containsKey(Constants.STATUS));
        assertFalse(fields.containsKey(Constants.TOTAL_RECORDS));
        assertFalse(fields.containsKey(Constants.SUCCESSFUL_RECORDS_COUNT));
        assertFalse(fields.containsKey(Constants.FAILED_RECORDS_COUNT));
    }

    @Test
    void updateStatus_cassandraThrows_isCaughtSilently() {
        doThrow(new RuntimeException("db down")).when(cassandraOperation)
                .updateRecord(anyString(), anyString(), anyMap(), anyMap());
        consumer.updateOrgHierarchyMappingBulkUploadStatus("org1", "id1", "FAILED", 1, 0, 1);
        verify(cassandraOperation).updateRecord(anyString(), anyString(), anyMap(), anyMap());
    }

    // ---------------- validateReceivedKafkaMessage ----------------

    @Test
    @SuppressWarnings("unchecked")
    void validate_allFieldsPresent_returnsEmptyList() throws Exception {
        HashMap<String, String> input = new HashMap<>();
        input.put(Constants.ROOT_ORG_ID, "r1");
        input.put(Constants.IDENTIFIER, "i1");
        input.put(Constants.FILE_NAME, "f1");
        input.put(Constants.X_AUTH_TOKEN, "t1");
        input.put(Constants.FRAMEWORK_ID, "fw1");

        List<String> errors = invoke("validateReceivedKafkaMessage", new Class[]{HashMap.class}, input);
        assertTrue(errors.isEmpty());
    }

    @Test
    @SuppressWarnings("unchecked")
    void validate_allFieldsMissing_returnsAllErrors() throws Exception {
        HashMap<String, String> input = new HashMap<>();
        List<String> errors = invoke("validateReceivedKafkaMessage", new Class[]{HashMap.class}, input);
        assertEquals(5, errors.size());
    }

    // ---------------- buildCreateTermRequest ----------------

    @Test
    @SuppressWarnings("unchecked")
    void buildCreateTermRequest_buildsExpectedStructure() throws Exception {
        Map<String, Object> createReq = invoke("buildCreateTermRequest",
                new Class[]{String.class, String.class, String.class, String.class, String.class, String.class},
                "OrgName<org123>", "L1", "ParentId", "ParentOrg", "code123", "user1");

        Map<String, Object> requestBody = (Map<String, Object>) createReq.get(Constants.REQUEST);
        Map<String, Object> termReq = (Map<String, Object>) requestBody.get(Constants.TERM);
        assertEquals("code123", termReq.get(Constants.CODE));
        assertEquals("L1", termReq.get(Constants.CATEGORY));
        assertEquals("OrgName", termReq.get(Constants.NAME));

        Map<String, Object> additionalProps = (Map<String, Object>) termReq.get(Constants.ADDITIONAL_PROPERTIES);
        assertEquals("org123", additionalProps.get(Constants.ORG_ID));
        assertEquals("ParentOrg", additionalProps.get(Constants.PARENT_ORG_NAME));
        assertEquals("user1", additionalProps.get(Constants.CREATED_BY));
    }

    // ---------------- extractIdentifier / extractName ----------------

    @Test
    void extractIdentifierAndName_nullInput_returnsNull() throws Exception {
        assertNull(invoke("extractIdentifier", new Class[]{String.class}, new Object[]{null}));
        assertNull(invoke("extractName", new Class[]{String.class}, new Object[]{null}));
    }

    @Test
    void extractIdentifierAndName_withBrackets_parsesBoth() throws Exception {
        String identifier = invoke("extractIdentifier", new Class[]{String.class}, "Alpha Org<org999>");
        String name = invoke("extractName", new Class[]{String.class}, "Alpha Org<org999>");
        assertEquals("org999", identifier);
        assertEquals("Alpha Org", name);
    }

    @Test
    void extractIdentifierAndName_withoutBrackets_identifierNullNameFull() throws Exception {
        String identifier = invoke("extractIdentifier", new Class[]{String.class}, "PlainName");
        String name = invoke("extractName", new Class[]{String.class}, "PlainName");
        assertNull(identifier);
        assertEquals("PlainName", name);
    }

    // ---------------- publishFramework ----------------

    @Test
    void publishFramework_success_returnsTrue() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkPublishPath()).thenReturn("/publish");
        Map<String, Object> resp = new HashMap<>();
        resp.put("responseCode", "OK");
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(resp);

        XSSFWorkbook wb = new XSSFWorkbook();
        wb.createSheet("Sheet1");

        boolean result = invoke("publishFramework",
                new Class[]{String.class, String.class, XSSFWorkbook.class, int.class},
                "fw1", "org1", wb, 2);
        assertTrue(result);
        wb.close();
    }

    @Test
    void publishFramework_failure_returnsFalseAndWritesErrorRow() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkPublishPath()).thenReturn("/publish");
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(null);

        XSSFWorkbook wb = new XSSFWorkbook();
        Sheet sheet = wb.createSheet("Sheet1");
        sheet.createRow(0).createCell(0).setCellValue("Header");

        boolean result = invoke("publishFramework",
                new Class[]{String.class, String.class, XSSFWorkbook.class, int.class},
                "fw1", "org1", wb, 2);
        assertFalse(result);
        assertEquals(1, sheet.getLastRowNum());
        wb.close();
    }

    @Test
    void publishFramework_failureAndExcelWriteThrows_stillReturnsFalse() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkPublishPath()).thenReturn("/publish");
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(null);
        XSSFWorkbook wb = mock(XSSFWorkbook.class);
        when(wb.getSheetAt(0)).thenThrow(new RuntimeException("corrupt workbook"));

        boolean result = invoke("publishFramework",
                new Class[]{String.class, String.class, XSSFWorkbook.class, int.class},
                "fw1", "org1", wb, 2);
        assertFalse(result);
    }

    // ---------------- findTermInFramework / findTermInFrameworkByIdentifier ----------------

    private List<Map<String, Object>> buildFrameworkData() {
        Map<String, Object> term = new HashMap<>();
        term.put(Constants.NAME, "Alpha");
        term.put(Constants.CODE, "c1");
        Map<String, Object> additionalProps = new HashMap<>();
        additionalProps.put(Constants.IDENTIFIER, "id1");
        term.put(Constants.ADDITIONAL_PROPERTIES, additionalProps);

        Map<String, Object> category = new HashMap<>();
        category.put(Constants.NAME, "L1");
        category.put(Constants.TERMS, new ArrayList<>(Collections.singletonList(term)));

        List<Map<String, Object>> frameworkData = new ArrayList<>();
        frameworkData.add(category);
        return frameworkData;
    }

    @Test
    @SuppressWarnings("unchecked")
    void findTermInFramework_byIdentifier_found() throws Exception {
        List<Map<String, Object>> frameworkData = buildFrameworkData();
        Map<String, Object> found = invoke("findTermInFramework",
                new Class[]{List.class, String.class, String.class}, frameworkData, "L1", "Alpha<id1>");
        assertNotNull(found);
        assertEquals("Alpha", found.get(Constants.NAME));
    }

    @Test
    @SuppressWarnings("unchecked")
    void findTermInFramework_byName_found() throws Exception {
        List<Map<String, Object>> frameworkData = buildFrameworkData();
        Map<String, Object> found = invoke("findTermInFramework",
                new Class[]{List.class, String.class, String.class}, frameworkData, "L1", "Alpha");
        assertNotNull(found);
    }

    @Test
    @SuppressWarnings("unchecked")
    void findTermInFramework_notFound_returnsNull() throws Exception {
        List<Map<String, Object>> frameworkData = buildFrameworkData();
        Map<String, Object> found = invoke("findTermInFramework",
                new Class[]{List.class, String.class, String.class}, frameworkData, "L1", "Unknown<xyz>");
        assertNull(found);
    }

    @Test
    @SuppressWarnings("unchecked")
    void findTermInFrameworkByIdentifier_categoryMissing_returnsNull() throws Exception {
        List<Map<String, Object>> frameworkData = buildFrameworkData();
        Map<String, Object> found = invoke("findTermInFrameworkByIdentifier",
                new Class[]{List.class, String.class, String.class}, frameworkData, "L2", "id1");
        assertNull(found);
    }

    // ---------------- updateFrameworkDataWithNewTerm / updateAssociationsInFrameworkData ----------------

    @Test
    @SuppressWarnings("unchecked")
    void updateFrameworkDataWithNewTerm_createsTermsListWhenAbsent() throws Exception {
        Map<String, Object> category = new HashMap<>();
        category.put(Constants.NAME, "L1");
        List<Map<String, Object>> frameworkData = new ArrayList<>();
        frameworkData.add(category);

        Map<String, Object> newTerm = new HashMap<>();
        newTerm.put(Constants.NAME, "NewTerm");

        invoke("updateFrameworkDataWithNewTerm", new Class[]{List.class, String.class, Map.class},
                frameworkData, "L1", newTerm);

        List<Map<String, Object>> terms = (List<Map<String, Object>>) category.get(Constants.TERMS);
        assertEquals(1, terms.size());
        assertEquals("NewTerm", terms.get(0).get(Constants.NAME));
    }

    @Test
    @SuppressWarnings("unchecked")
    void updateAssociationsInFrameworkData_updatesMatchingTerm() throws Exception {
        List<Map<String, Object>> frameworkData = buildFrameworkData();
        List<Map<String, Object>> associations = Collections.singletonList(new HashMap<>());

        invoke("updateAssociationsInFrameworkData", new Class[]{List.class, String.class, String.class, List.class},
                frameworkData, "L1", "c1", associations);

        Map<String, Object> category = frameworkData.get(0);
        List<Map<String, Object>> terms = (List<Map<String, Object>>) category.get(Constants.TERMS);
        assertEquals(associations, terms.get(0).get(Constants.ASSOCIATIONS));
    }

    // ---------------- updateRequestObject ----------------

    @Test
    @SuppressWarnings("unchecked")
    void updateRequestObject_buildsExpectedStructure() throws Exception {
        List<Map<String, Object>> associations = Collections.singletonList(new HashMap<>());
        Map<String, Object> req = invoke("updateRequestObject", new Class[]{List.class}, associations);
        Map<String, Object> requestBody = (Map<String, Object>) req.get(Constants.REQUEST);
        Map<String, Object> termReq = (Map<String, Object>) requestBody.get(Constants.TERM);
        assertEquals(associations, termReq.get(Constants.ASSOCIATIONS));
    }

    // ---------------- updateFrameworkTerm / createFrameworkTerm ----------------

    @Test
    @SuppressWarnings("unchecked")
    void updateFrameworkTerm_success_returnsResult() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkTermUpdatePath()).thenReturn("/term/update");
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.NODE_ID, "n1");
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESPONSE_CODE, Constants.OK);
        resp.put(Constants.RESULT, resultMap);
        when(outboundRequestHandler.fetchResultUsingPatch(anyString(), any(), any())).thenReturn(resp);

        Map<String, Object> req = new HashMap<>();
        Map<String, Object> result = invoke("updateFrameworkTerm",
                new Class[]{String.class, Map.class, String.class, String.class}, "fw1", req, "L1", "c1");
        assertEquals(resultMap, result);
    }

    @Test
    void updateFrameworkTerm_failure_returnsNull() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkTermUpdatePath()).thenReturn("/term/update");
        when(outboundRequestHandler.fetchResultUsingPatch(anyString(), any(), any())).thenReturn(null);

        Map<String, Object> req = new HashMap<>();
        Object result = invoke("updateFrameworkTerm",
                new Class[]{String.class, Map.class, String.class, String.class}, "fw1", req, "L1", "c1");
        assertNull(result);
    }

    @Test
    @SuppressWarnings("unchecked")
    void createFrameworkTerm_success_returnsResult() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkTermCreatePath()).thenReturn("/term/create");
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.NODE_ID, Collections.singletonList("n1"));
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESPONSE_CODE, Constants.OK);
        resp.put(Constants.RESULT, resultMap);
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any())).thenReturn(resp);

        Map<String, Object> req = new HashMap<>();
        Map<String, Object> result = invoke("createFrameworkTerm",
                new Class[]{String.class, Map.class, String.class}, "fw1", req, "L1");
        assertEquals(resultMap, result);
    }

    @Test
    void createFrameworkTerm_failure_returnsNull() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkTermCreatePath()).thenReturn("/term/create");
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any())).thenReturn(null);

        Map<String, Object> req = new HashMap<>();
        Object result = invoke("createFrameworkTerm",
                new Class[]{String.class, Map.class, String.class}, "fw1", req, "L1");
        assertNull(result);
    }

    // ---------------- getMasterCompetencyFrameworkData / populateDataFromFrameworkTerm ----------------

    @Test
    @SuppressWarnings("unchecked")
    void populateDataFromFrameworkTerm_success_returnsCategories() throws Exception {
        when(serverProperties.getMaxRetries()).thenReturn(2);
        when(serverProperties.getDelayMs()).thenReturn(1);
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameWorkPath()).thenReturn("/framework");

        List<Map<String, Object>> categories = Collections.singletonList(new HashMap<>());
        Map<String, Object> framework = new HashMap<>();
        framework.put(Constants.CATEGORIES, categories);
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.FRAMEWORK, framework);
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.RESPONSE_CODE, Constants.OK);
        response.put(Constants.RESULT, result);
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), any())).thenReturn(response);

        List<Map<String, Object>> actual = invoke("populateDataFromFrameworkTerm", new Class[]{String.class}, "fw1");
        assertEquals(categories, actual);
    }

    @Test
    void populateDataFromFrameworkTerm_allAttemptsFail_returnsEmptyList() throws Exception {
        when(serverProperties.getMaxRetries()).thenReturn(1);
        when(serverProperties.getDelayMs()).thenReturn(1);
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameWorkPath()).thenReturn("/framework");
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), any())).thenReturn(null);

        List<Map<String, Object>> actual = invoke("populateDataFromFrameworkTerm", new Class[]{String.class}, "fw1");
        assertTrue(actual.isEmpty());
    }

    @Test
    @SuppressWarnings("unchecked")
    void getMasterCompetencyFrameworkData_delegates() throws Exception {
        when(serverProperties.getMaxRetries()).thenReturn(1);
        when(serverProperties.getDelayMs()).thenReturn(1);
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameWorkPath()).thenReturn("/framework");
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), any())).thenReturn(null);

        List<Map<String, Object>> actual = invoke("getMasterCompetencyFrameworkData", new Class[]{String.class}, "fw1");
        assertTrue(actual.isEmpty());
    }

    // ---------------- processFrameworkCreate ----------------

    @Test
    @SuppressWarnings("unchecked")
    void processFrameworkCreate_success_returnsFrameworkId() {
        when(serverProperties.getKnowledgeMS()).thenReturn("http://km");
        when(serverProperties.getFrameworkCopy()).thenReturn("/copy");
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.NODE_ID, "fw999");
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESPONSE_CODE, Constants.OK);
        resp.put(Constants.RESULT, resultMap);
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(resp);

        String fwName = consumer.processFrameworkCreate("master_fw", "org1");
        assertEquals("fw999", fwName);
    }

    @Test
    void processFrameworkCreate_nonOkResponse_returnsEmptyString() {
        when(serverProperties.getKnowledgeMS()).thenReturn("http://km");
        when(serverProperties.getFrameworkCopy()).thenReturn("/copy");
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESPONSE_CODE, "FAILED");
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(resp);

        String fwName = consumer.processFrameworkCreate("master_fw", "org1");
        assertEquals("", fwName);
    }

    @Test
    void processFrameworkCreate_exception_returnsEmptyString() {
        when(serverProperties.getKnowledgeMS()).thenReturn("http://km");
        when(serverProperties.getFrameworkCopy()).thenReturn("/copy");
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), anyMap(), anyMap()))
                .thenThrow(new RuntimeException("down"));

        String fwName = consumer.processFrameworkCreate("master_fw", "org1");
        assertEquals("", fwName);
    }

    // ---------------- createFrameworkRequest / createOrgHierarchyRequestMap ----------------

    @Test
    @SuppressWarnings("unchecked")
    void createFrameworkRequest_buildsExpectedStructure() {
        Map<String, Object> request = OrgHierarchyBulkUploadConsumer.createFrameworkRequest("org1", "masterFw");
        Map<String, Object> framework = (Map<String, Object>) request.get("framework");
        assertEquals("org1", framework.get(Constants.OWNER));
        assertNotNull(framework.get(Constants.NAME));
        assertNotNull(framework.get(Constants.DESCRIPTION));
    }

    @Test
    @SuppressWarnings("unchecked")
    void createOrgHierarchyRequestMap_buildsExpectedStructure() {
        Map<String, Object> outer = OrgHierarchyBulkUploadConsumer.createOrgHierarchyRequestMap(
                "org1", "fwIdKey", "fwStatusKey", "fw1", "Completed");
        Map<String, Object> request = (Map<String, Object>) outer.get(Constants.REQUEST);
        assertEquals("org1", request.get(Constants.ORGANISATION_ID));
        assertEquals("fw1", request.get("fwIdKey"));
        assertEquals("Completed", request.get("fwStatusKey"));
    }

    // ---------------- retireFramework ----------------

    @Test
    void retireFramework_success_logsSuccessfully() throws Exception {
        when(serverProperties.getLearningServiceVMBaseUrl()).thenReturn("http://learning");
        when(serverProperties.getFrameworkRetireEndpointUrl()).thenReturn("/retire");
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.NODE_ID, "fw1");
        resultMap.put(Constants.VERSION_KEY, "v1");
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESPONSE_CODE, Constants.OK);
        resp.put(Constants.RESULT, resultMap);
        when(outboundRequestHandler.fetchResultUsingDelete(anyString(), any(), anyMap())).thenReturn(resp);

        invoke("retireFramework", new Class[]{String.class, String.class, String.class}, "fw1", "user1", "org1");
        verify(outboundRequestHandler).fetchResultUsingDelete(anyString(), any(), anyMap());
    }

    @Test
    void retireFramework_nonMapResponse_logsError() throws Exception {
        when(serverProperties.getLearningServiceVMBaseUrl()).thenReturn("http://learning");
        when(serverProperties.getFrameworkRetireEndpointUrl()).thenReturn("/retire");
        when(outboundRequestHandler.fetchResultUsingDelete(anyString(), any(), anyMap())).thenReturn(null);

        invoke("retireFramework", new Class[]{String.class, String.class, String.class}, "fw1", "user1", "org1");
        verify(outboundRequestHandler).fetchResultUsingDelete(anyString(), any(), anyMap());
    }

    @Test
    void retireFramework_exceptionIsCaught() throws Exception {
        when(serverProperties.getLearningServiceVMBaseUrl()).thenReturn("http://learning");
        when(serverProperties.getFrameworkRetireEndpointUrl()).thenReturn("/retire");
        when(outboundRequestHandler.fetchResultUsingDelete(anyString(), any(), anyMap()))
                .thenThrow(new RuntimeException("delete failed"));

        invoke("retireFramework", new Class[]{String.class, String.class, String.class}, "fw1", "user1", "org1");
        verify(outboundRequestHandler).fetchResultUsingDelete(anyString(), any(), anyMap());
    }

    // ---------------- fetchLatestAssociationsFromKM ----------------

    @Test
    @SuppressWarnings("unchecked")
    void fetchLatestAssociations_withExistingList_returnsThem() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkTermReadPath()).thenReturn("/term");
        List<Map<String, Object>> existing = Collections.singletonList(new HashMap<>());
        Map<String, Object> termData = new HashMap<>();
        termData.put(Constants.ASSOCIATIONS, existing);
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.TERM, termData);
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESPONSE_CODE, Constants.OK);
        resp.put(Constants.RESULT, resultMap);
        when(outboundRequestHandler.fetchResult(anyString())).thenReturn(resp);

        List<Map<String, Object>> actual = invoke("fetchLatestAssociationsFromKM",
                new Class[]{String.class, String.class, String.class}, "fw1", "L1", "c1");
        assertEquals(existing, actual);
    }

    @Test
    void fetchLatestAssociations_noExistingAssociations_returnsEmptyList() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkTermReadPath()).thenReturn("/term");
        Map<String, Object> termData = new HashMap<>();
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.TERM, termData);
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESPONSE_CODE, Constants.OK);
        resp.put(Constants.RESULT, resultMap);
        when(outboundRequestHandler.fetchResult(anyString())).thenReturn(resp);

        List<Map<String, Object>> actual = invoke("fetchLatestAssociationsFromKM",
                new Class[]{String.class, String.class, String.class}, "fw1", "L1", "c1");
        assertTrue(actual.isEmpty());
    }

    @Test
    void fetchLatestAssociations_nonOkResponse_returnsEmptyList() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkTermReadPath()).thenReturn("/term");
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESPONSE_CODE, "FAILED");
        when(outboundRequestHandler.fetchResult(anyString())).thenReturn(resp);

        List<Map<String, Object>> actual = invoke("fetchLatestAssociationsFromKM",
                new Class[]{String.class, String.class, String.class}, "fw1", "L1", "c1");
        assertTrue(actual.isEmpty());
    }

    @Test
    void fetchLatestAssociations_nullResponse_returnsEmptyList() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkTermReadPath()).thenReturn("/term");
        when(outboundRequestHandler.fetchResult(anyString())).thenReturn(null);

        List<Map<String, Object>> actual = invoke("fetchLatestAssociationsFromKM",
                new Class[]{String.class, String.class, String.class}, "fw1", "L1", "c1");
        assertTrue(actual.isEmpty());
    }

    @Test
    void fetchLatestAssociations_exceptionIsCaught_returnsEmptyList() throws Exception {
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkTermReadPath()).thenReturn("/term");
        when(outboundRequestHandler.fetchResult(anyString())).thenThrow(new RuntimeException("km down"));

        List<Map<String, Object>> actual = invoke("fetchLatestAssociationsFromKM",
                new Class[]{String.class, String.class, String.class}, "fw1", "L1", "c1");
        assertTrue(actual.isEmpty());
    }

    // ---------------- processHierarchyRow ----------------

    @SuppressWarnings("unchecked")
    private Object[] rowArgs(List<String> levels, List<String> categories, Map<String, Object> termPositionMap,
                              Map<String, String> childToParentMap, List<String> errors, List<Map<String, Object>> frameworkData) {
        return new Object[]{levels, categories, "fw1", frameworkData, errors, termPositionMap, "user1", childToParentMap};
    }

    private Class<?>[] rowParamTypes() {
        return new Class[]{List.class, List.class, String.class, List.class, List.class, Map.class, String.class, Map.class};
    }

    @Test
    void processHierarchyRow_l1Empty_addsError() throws Exception {
        List<String> levels = java.util.Arrays.asList("", "Child<id2>");
        List<String> categories = java.util.Arrays.asList("L1", "L2");
        List<String> errors = new ArrayList<>();
        invoke("processHierarchyRow", rowParamTypes(),
                rowArgs(levels, categories, new HashMap<>(), new HashMap<>(), errors, new ArrayList<>()));
        assertEquals(1, errors.size());
        assertTrue(errors.get(0).contains("Top-level organization"));
    }

    @Test
    void processHierarchyRow_invalidFormat_addsError() throws Exception {
        List<String> levels = java.util.Arrays.asList("NoBracketsHere");
        List<String> categories = java.util.Arrays.asList("L1");
        List<String> errors = new ArrayList<>();
        invoke("processHierarchyRow", rowParamTypes(),
                rowArgs(levels, categories, new HashMap<>(), new HashMap<>(), errors, new ArrayList<>()));
        assertEquals(1, errors.size());
        assertTrue(errors.get(0).contains("Invalid format"));
    }

    @Test
    void processHierarchyRow_orgNotInMasterData_addsError() throws Exception {
        when(frameworkUtil.getMasterData(anyString())).thenReturn(new ArrayList<>());
        List<String> levels = java.util.Arrays.asList("Org1<id1>");
        List<String> categories = java.util.Arrays.asList("L1");
        List<String> errors = new ArrayList<>();
        invoke("processHierarchyRow", rowParamTypes(),
                rowArgs(levels, categories, new HashMap<>(), new HashMap<>(), errors, new ArrayList<>()));
        assertEquals(1, errors.size());
        assertTrue(errors.get(0).contains("does not exist in the master data"));
    }

    @Test
    void processHierarchyRow_existingTermSameCategoryAndLevel_continuesWithoutError() throws Exception {
        Map<String, Object> existingTerm = new HashMap<>();
        existingTerm.put(Constants.CODE, "c1");
        existingTerm.put(Constants.NAME, "Org1");
        Map<String, Object> termPositionMap = new HashMap<>();
        termPositionMap.put("id1", newTermPosition("L1", 0, existingTerm));

        List<String> levels = java.util.Arrays.asList("Org1<id1>");
        List<String> categories = java.util.Arrays.asList("L1");
        List<String> errors = new ArrayList<>();
        invoke("processHierarchyRow", rowParamTypes(),
                rowArgs(levels, categories, termPositionMap, new HashMap<>(), errors, new ArrayList<>()));
        assertTrue(errors.isEmpty());
        verifyNoInteractions(frameworkUtil);
    }

    @Test
    void processHierarchyRow_existingTermDifferentCategory_addsError() throws Exception {
        Map<String, Object> existingTerm = new HashMap<>();
        Map<String, Object> termPositionMap = new HashMap<>();
        termPositionMap.put("id1", newTermPosition("L2", 1, existingTerm));

        List<String> levels = java.util.Arrays.asList("Org1<id1>");
        List<String> categories = java.util.Arrays.asList("L1");
        List<String> errors = new ArrayList<>();
        invoke("processHierarchyRow", rowParamTypes(),
                rowArgs(levels, categories, termPositionMap, new HashMap<>(), errors, new ArrayList<>()));
        assertEquals(1, errors.size());
        assertTrue(errors.get(0).contains("multiple levels/categories"));
    }

    @Test
    void processHierarchyRow_multipleParentsConflict_addsError() throws Exception {
        Map<String, Object> masterOrg = new HashMap<>();
        masterOrg.put(Constants.ID, "id1");
        masterOrg.put(Constants.ORG_NAME, "Org1");
        Map<String, Object> masterOrg2 = new HashMap<>();
        masterOrg2.put(Constants.ID, "id2");
        masterOrg2.put(Constants.ORG_NAME, "Org2");
        when(frameworkUtil.getMasterData(anyString())).thenReturn(java.util.Arrays.asList(masterOrg, masterOrg2));

        Map<String, String> childToParentMap = new HashMap<>();
        childToParentMap.put("id2", "otherParentId");

        List<String> levels = java.util.Arrays.asList("Org1<id1>", "Org2<id2>");
        List<String> categories = java.util.Arrays.asList("L1", "L2");
        List<String> errors = new ArrayList<>();
        invoke("processHierarchyRow", rowParamTypes(),
                rowArgs(levels, categories, new HashMap<>(), childToParentMap, errors, buildFrameworkData()));
        assertEquals(1, errors.size());
        assertTrue(errors.get(0).contains("multiple parents"));
    }

    @Test
    void processHierarchyRow_circularReference_addsError() throws Exception {
        Map<String, Object> masterOrg = new HashMap<>();
        masterOrg.put(Constants.ID, "id1");
        masterOrg.put(Constants.ORG_NAME, "Org1");
        Map<String, Object> masterOrg2 = new HashMap<>();
        masterOrg2.put(Constants.ID, "id2");
        masterOrg2.put(Constants.ORG_NAME, "Org2");
        when(frameworkUtil.getMasterData(anyString())).thenReturn(java.util.Arrays.asList(masterOrg, masterOrg2));

        Map<String, String> childToParentMap = new HashMap<>();
        childToParentMap.put("id1", "id2");

        List<String> levels = java.util.Arrays.asList("Org1<id1>", "Org2<id2>");
        List<String> categories = java.util.Arrays.asList("L1", "L2");
        List<String> errors = new ArrayList<>();
        invoke("processHierarchyRow", rowParamTypes(),
                rowArgs(levels, categories, new HashMap<>(), childToParentMap, errors, buildFrameworkData()));
        assertEquals(1, errors.size());
        assertTrue(errors.get(0).contains("Circular reference"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void processHierarchyRow_createTermFails_addsError() throws Exception {
        Map<String, Object> masterOrg = new HashMap<>();
        masterOrg.put(Constants.ID, "id1");
        masterOrg.put(Constants.ORG_NAME, "Org1");
        when(frameworkUtil.getMasterData(anyString())).thenReturn(Collections.singletonList(masterOrg));
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkTermCreatePath()).thenReturn("/term/create");
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any())).thenReturn(null);

        List<String> levels = java.util.Arrays.asList("Org1<id1>");
        List<String> categories = java.util.Arrays.asList("L1");
        List<String> errors = new ArrayList<>();
        invoke("processHierarchyRow", rowParamTypes(),
                rowArgs(levels, categories, new HashMap<>(), new HashMap<>(), errors, new ArrayList<>()));
        assertEquals(1, errors.size());
        assertTrue(errors.get(0).contains("Failed to create term"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void processHierarchyRow_twoLevelsCreateSuccessWithNewAssociation_noErrors() throws Exception {
        Map<String, Object> masterOrg1 = new HashMap<>();
        masterOrg1.put(Constants.ID, "id1");
        masterOrg1.put(Constants.ORG_NAME, "Org1");
        Map<String, Object> masterOrg2 = new HashMap<>();
        masterOrg2.put(Constants.ID, "id2");
        masterOrg2.put(Constants.ORG_NAME, "Org2");
        when(frameworkUtil.getMasterData(anyString())).thenReturn(java.util.Arrays.asList(masterOrg1, masterOrg2));

        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkTermCreatePath()).thenReturn("/term/create");
        when(serverProperties.getKmFrameworkTermReadPath()).thenReturn("/term");
        when(serverProperties.getKmFrameworkTermUpdatePath()).thenReturn("/term/update");

        Map<String, Object> createResult1 = new HashMap<>();
        createResult1.put(Constants.NODE_ID, Collections.singletonList("node1"));
        Map<String, Object> createResp1 = new HashMap<>();
        createResp1.put(Constants.RESPONSE_CODE, Constants.OK);
        createResp1.put(Constants.RESULT, createResult1);

        Map<String, Object> createResult2 = new HashMap<>();
        createResult2.put(Constants.NODE_ID, Collections.singletonList("node2"));
        Map<String, Object> createResp2 = new HashMap<>();
        createResp2.put(Constants.RESPONSE_CODE, Constants.OK);
        createResp2.put(Constants.RESULT, createResult2);

        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(createResp1, createResp2);

        when(outboundRequestHandler.fetchResult(anyString())).thenReturn(null);

        Map<String, Object> updateResult = new HashMap<>();
        updateResult.put(Constants.NODE_ID, "node2");
        Map<String, Object> updateResp = new HashMap<>();
        updateResp.put(Constants.RESPONSE_CODE, Constants.OK);
        updateResp.put(Constants.RESULT, updateResult);
        when(outboundRequestHandler.fetchResultUsingPatch(anyString(), any(), any())).thenReturn(updateResp);

        List<String> levels = java.util.Arrays.asList("Org1<id1>", "Org2<id2>");
        List<String> categories = java.util.Arrays.asList("L1", "L2");
        List<String> errors = new ArrayList<>();
        invoke("processHierarchyRow", rowParamTypes(),
                rowArgs(levels, categories, new HashMap<>(), new HashMap<>(), errors, new ArrayList<>()));
        assertTrue(errors.isEmpty(), "Expected no errors but got: " + errors);
    }

    @Test
    @SuppressWarnings("unchecked")
    void processHierarchyRow_associationUpdateFails_addsError() throws Exception {
        Map<String, Object> masterOrg1 = new HashMap<>();
        masterOrg1.put(Constants.ID, "id1");
        masterOrg1.put(Constants.ORG_NAME, "Org1");
        Map<String, Object> masterOrg2 = new HashMap<>();
        masterOrg2.put(Constants.ID, "id2");
        masterOrg2.put(Constants.ORG_NAME, "Org2");
        when(frameworkUtil.getMasterData(anyString())).thenReturn(java.util.Arrays.asList(masterOrg1, masterOrg2));

        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkTermCreatePath()).thenReturn("/term/create");
        when(serverProperties.getKmFrameworkTermReadPath()).thenReturn("/term");
        when(serverProperties.getKmFrameworkTermUpdatePath()).thenReturn("/term/update");

        Map<String, Object> createResult1 = new HashMap<>();
        createResult1.put(Constants.NODE_ID, Collections.singletonList("node1"));
        Map<String, Object> createResp1 = new HashMap<>();
        createResp1.put(Constants.RESPONSE_CODE, Constants.OK);
        createResp1.put(Constants.RESULT, createResult1);

        Map<String, Object> createResult2 = new HashMap<>();
        createResult2.put(Constants.NODE_ID, Collections.singletonList("node2"));
        Map<String, Object> createResp2 = new HashMap<>();
        createResp2.put(Constants.RESPONSE_CODE, Constants.OK);
        createResp2.put(Constants.RESULT, createResult2);

        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(createResp1, createResp2);
        when(outboundRequestHandler.fetchResult(anyString())).thenReturn(null);
        when(outboundRequestHandler.fetchResultUsingPatch(anyString(), any(), any())).thenReturn(null);

        List<String> levels = java.util.Arrays.asList("Org1<id1>", "Org2<id2>");
        List<String> categories = java.util.Arrays.asList("L1", "L2");
        List<String> errors = new ArrayList<>();
        invoke("processHierarchyRow", rowParamTypes(),
                rowArgs(levels, categories, new HashMap<>(), new HashMap<>(), errors, new ArrayList<>()));
        assertEquals(1, errors.size());
        assertTrue(errors.get(0).contains("Failed to associate"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void processHierarchyRow_termAlreadyInFrameworkData_skipsCreation() throws Exception {
        Map<String, Object> masterOrg1 = new HashMap<>();
        masterOrg1.put(Constants.ID, "id1");
        masterOrg1.put(Constants.ORG_NAME, "Org1");
        when(frameworkUtil.getMasterData(anyString())).thenReturn(Collections.singletonList(masterOrg1));

        List<Map<String, Object>> frameworkData = buildFrameworkData();
        // Existing term identifier is "id1" with category "L1" so findTermInFramework will find it directly.
        List<String> levels = java.util.Arrays.asList("Alpha<id1>");
        List<String> categories = java.util.Arrays.asList("L1");
        List<String> errors = new ArrayList<>();
        invoke("processHierarchyRow", rowParamTypes(),
                rowArgs(levels, categories, new HashMap<>(), new HashMap<>(), errors, frameworkData));
        assertTrue(errors.isEmpty());
        verify(outboundRequestHandler, never()).fetchResultUsingPost(anyString(), any(), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void processHierarchyRow_associationAlreadyExists_skipsUpdateCall() throws Exception {
        Map<String, Object> masterOrg1 = new HashMap<>();
        masterOrg1.put(Constants.ID, "id1");
        masterOrg1.put(Constants.ORG_NAME, "Org1");
        Map<String, Object> masterOrg2 = new HashMap<>();
        masterOrg2.put(Constants.ID, "id2");
        masterOrg2.put(Constants.ORG_NAME, "Org2");
        when(frameworkUtil.getMasterData(anyString())).thenReturn(java.util.Arrays.asList(masterOrg1, masterOrg2));

        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameworkTermCreatePath()).thenReturn("/term/create");
        when(serverProperties.getKmFrameworkTermReadPath()).thenReturn("/term");

        Map<String, Object> createResult1 = new HashMap<>();
        createResult1.put(Constants.NODE_ID, Collections.singletonList("node1"));
        Map<String, Object> createResp1 = new HashMap<>();
        createResp1.put(Constants.RESPONSE_CODE, Constants.OK);
        createResp1.put(Constants.RESULT, createResult1);

        Map<String, Object> createResult2 = new HashMap<>();
        createResult2.put(Constants.NODE_ID, Collections.singletonList("node2"));
        Map<String, Object> createResp2 = new HashMap<>();
        createResp2.put(Constants.RESPONSE_CODE, Constants.OK);
        createResp2.put(Constants.RESULT, createResult2);

        when(outboundRequestHandler.fetchResultUsingPost(anyString(), any(), any()))
                .thenReturn(createResp1, createResp2);

        // Existing association already contains the child "node2" identifier.
        Map<String, Object> existingAssoc = new HashMap<>();
        existingAssoc.put(Constants.IDENTIFIER, "node2");
        Map<String, Object> termData = new HashMap<>();
        termData.put(Constants.ASSOCIATIONS, Collections.singletonList(existingAssoc));
        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put(Constants.TERM, termData);
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESPONSE_CODE, Constants.OK);
        resp.put(Constants.RESULT, resultMap);
        when(outboundRequestHandler.fetchResult(anyString())).thenReturn(resp);

        List<String> levels = java.util.Arrays.asList("Org1<id1>", "Org2<id2>");
        List<String> categories = java.util.Arrays.asList("L1", "L2");
        List<String> errors = new ArrayList<>();
        invoke("processHierarchyRow", rowParamTypes(),
                rowArgs(levels, categories, new HashMap<>(), new HashMap<>(), errors, new ArrayList<>()));
        assertTrue(errors.isEmpty(), "Expected no errors but got: " + errors);
        verify(outboundRequestHandler, never()).fetchResultUsingPatch(anyString(), any(), any());
    }

    // ---------------- retireFramework (additional branches) ----------------

    @Test
    void retireFramework_okResponseWithNullResult_logsWarning() throws Exception {
        when(serverProperties.getLearningServiceVMBaseUrl()).thenReturn("http://learning");
        when(serverProperties.getFrameworkRetireEndpointUrl()).thenReturn("/retire");
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESPONSE_CODE, Constants.OK);
        resp.put(Constants.RESULT, null);
        when(outboundRequestHandler.fetchResultUsingDelete(anyString(), any(), anyMap())).thenReturn(resp);

        invoke("retireFramework", new Class[]{String.class, String.class, String.class}, "fw1", "user1", "org1");
        verify(outboundRequestHandler).fetchResultUsingDelete(anyString(), any(), anyMap());
    }

    @Test
    void retireFramework_nonOkResponseCode_logsWarning() throws Exception {
        when(serverProperties.getLearningServiceVMBaseUrl()).thenReturn("http://learning");
        when(serverProperties.getFrameworkRetireEndpointUrl()).thenReturn("/retire");
        Map<String, Object> resp = new HashMap<>();
        resp.put(Constants.RESPONSE_CODE, "FAILED");
        when(outboundRequestHandler.fetchResultUsingDelete(anyString(), any(), anyMap())).thenReturn(resp);

        invoke("retireFramework", new Class[]{String.class, String.class, String.class}, "fw1", "user1", "org1");
        verify(outboundRequestHandler).fetchResultUsingDelete(anyString(), any(), anyMap());
    }

    // ---------------- processBulkHierarchyUpload (end-to-end via reflection) ----------------

    private File writeWorkbookToLocalBasePath(String fileName, List<String> headerNames, List<String> dataRow) throws Exception {
        File file = new File(Constants.LOCAL_BASE_PATH + fileName);
        File parent = file.getParentFile();
        if (parent != null) {
            parent.mkdirs();
        }
        try (XSSFWorkbook wb = new XSSFWorkbook()) {
            Sheet sheet = wb.createSheet("Sheet1");
            Row header = sheet.createRow(0);
            for (int i = 0; i < headerNames.size(); i++) {
                header.createCell(i).setCellValue(headerNames.get(i));
            }
            if (dataRow != null) {
                Row row = sheet.createRow(1);
                for (int i = 0; i < dataRow.size(); i++) {
                    row.createCell(i).setCellValue(dataRow.get(i));
                }
            }
            try (java.io.FileOutputStream fos = new java.io.FileOutputStream(file)) {
                wb.write(fos);
            }
        }
        return file;
    }

    private SBApiResponse okUploadResponse() {
        SBApiResponse resp = new SBApiResponse();
        resp.setResponseCode(HttpStatus.OK);
        return resp;
    }

    @Test
    void processBulkHierarchyUpload_noDataRows_marksFailedAndUploadsErrorFile() throws Exception {
        String fileName = "empty-upload-" + System.nanoTime() + ".xlsx";
        File file = writeWorkbookToLocalBasePath(fileName, java.util.Arrays.asList("L1"), null);
        try {
            when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(okUploadResponse());

            HashMap<String, String> inputDataMap = new HashMap<>();
            inputDataMap.put(Constants.FILE_NAME, fileName);
            inputDataMap.put(Constants.FRAMEWORK_ID, "org1_master");
            inputDataMap.put(Constants.IDENTIFIER, "ident1");
            inputDataMap.put(Constants.CREATED_BY, "user1");

            invoke("processBulkHierarchyUpload", new Class[]{HashMap.class}, inputDataMap);

            ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
            verify(cassandraOperation).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
            assertEquals(Constants.FAILED_UPPERCASE, captor.getValue().get(Constants.STATUS));
            verify(storageService).uploadFile(any(File.class), anyString(), anyString());
            verify(outboundRequestHandler, never()).fetchResultUsingPost(anyString(), any(), any());
        } finally {
            file.delete();
        }
    }

    @Test
    void processBulkHierarchyUpload_frameworkCreationFails_returnsEarlyWithoutStatusUpdate() throws Exception {
        String fileName = "fwfail-upload-" + System.nanoTime() + ".xlsx";
        File file = writeWorkbookToLocalBasePath(fileName, java.util.Arrays.asList("L1"), java.util.Arrays.asList("TestOrg<org1>"));
        try {
            when(serverProperties.getKnowledgeMS()).thenReturn("http://km");
            when(serverProperties.getFrameworkCopy()).thenReturn("/copy");
            when(serverProperties.getOrgHierarchyMasterFramework()).thenReturn("masterFw");
            when(serverProperties.getOrgHierarchyLevelCount()).thenReturn(1);
            // fetchResultUsingPost unmocked -> returns null -> processFrameworkCreate returns "" (blank)

            HashMap<String, String> inputDataMap = new HashMap<>();
            inputDataMap.put(Constants.FILE_NAME, fileName);
            inputDataMap.put(Constants.FRAMEWORK_ID, "org1_master");
            inputDataMap.put(Constants.IDENTIFIER, "ident1");
            inputDataMap.put(Constants.CREATED_BY, "user1");

            invoke("processBulkHierarchyUpload", new Class[]{HashMap.class}, inputDataMap);

            verify(storageService, never()).uploadFile(any(File.class), anyString(), anyString());
        } finally {
            file.delete();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void processBulkHierarchyUpload_fullSuccessFlow_marksSuccessfulAndRetires() throws Exception {
        String fileName = "success-upload-" + System.nanoTime() + ".xlsx";
        File file = writeWorkbookToLocalBasePath(fileName, java.util.Arrays.asList("L1"), java.util.Arrays.asList("TestOrg<org1>"));
        try {
            when(serverProperties.getKnowledgeMS()).thenReturn("http://km");
            when(serverProperties.getFrameworkCopy()).thenReturn("/copy");
            when(serverProperties.getOrgHierarchyMasterFramework()).thenReturn("masterFw");
            when(serverProperties.getOrgHierarchyLevelCount()).thenReturn(1);
            when(serverProperties.getKmBaseHost()).thenReturn("http://km2");
            when(serverProperties.getKmFrameworkPublishPath()).thenReturn("/publish");
            when(serverProperties.getKmFrameworkTermCreatePath()).thenReturn("/term/create");
            when(serverProperties.getMaxRetries()).thenReturn(0);
            when(serverProperties.getLearningServiceVMBaseUrl()).thenReturn("http://learning");
            when(serverProperties.getFrameworkRetireEndpointUrl()).thenReturn("/retire");
            when(serverProperties.getSbUrl()).thenReturn("http://sb");
            when(serverProperties.getUpdateOrgPath()).thenReturn("/update-org");

            when(frameworkUtil.getMasterData(anyString())).thenReturn(
                    Collections.singletonList(buildMasterOrg("org1", "TestOrg")));

            Map<String, Object> copyResult = new HashMap<>();
            copyResult.put(Constants.NODE_ID, "fw123");
            Map<String, Object> copyResp = new HashMap<>();
            copyResp.put(Constants.RESPONSE_CODE, Constants.OK);
            copyResp.put(Constants.RESULT, copyResult);
            when(outboundRequestHandler.fetchResultUsingPost(contains("/copy"), any(), any())).thenReturn(copyResp);

            Map<String, Object> publishResp = new HashMap<>();
            publishResp.put("responseCode", "OK");
            when(outboundRequestHandler.fetchResultUsingPost(contains("/publish"), any(), any())).thenReturn(publishResp);

            Map<String, Object> termCreateResult = new HashMap<>();
            termCreateResult.put(Constants.NODE_ID, Collections.singletonList("node1"));
            Map<String, Object> termCreateResp = new HashMap<>();
            termCreateResp.put(Constants.RESPONSE_CODE, Constants.OK);
            termCreateResp.put(Constants.RESULT, termCreateResult);
            when(outboundRequestHandler.fetchResultUsingPost(contains("/term/create"), any(), any())).thenReturn(termCreateResp);

            when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(okUploadResponse());

            HashMap<String, String> inputDataMap = new HashMap<>();
            inputDataMap.put(Constants.FILE_NAME, fileName);
            inputDataMap.put(Constants.FRAMEWORK_ID, "org1_master");
            inputDataMap.put(Constants.IDENTIFIER, "ident1");
            inputDataMap.put(Constants.CREATED_BY, "user1");

            invoke("processBulkHierarchyUpload", new Class[]{HashMap.class}, inputDataMap);

            ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
            verify(cassandraOperation).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
            assertEquals(Constants.SUCCESSFUL_UPPERCASE, captor.getValue().get(Constants.STATUS));
            verify(storageService).uploadFile(any(File.class), anyString(), anyString());
            verify(outboundRequestHandler).fetchResultUsingDelete(anyString(), any(), anyMap());
        } finally {
            file.delete();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void processBulkHierarchyUpload_allRowsFail_marksFailedAndRetiresNewFramework() throws Exception {
        String fileName = "allfail-upload-" + System.nanoTime() + ".xlsx";
        File file = writeWorkbookToLocalBasePath(fileName, java.util.Arrays.asList("L1"), java.util.Arrays.asList("TestOrg<org1>"));
        try {
            when(serverProperties.getKnowledgeMS()).thenReturn("http://km");
            when(serverProperties.getFrameworkCopy()).thenReturn("/copy");
            when(serverProperties.getOrgHierarchyMasterFramework()).thenReturn("masterFw");
            when(serverProperties.getOrgHierarchyLevelCount()).thenReturn(1);
            when(serverProperties.getKmBaseHost()).thenReturn("http://km2");
            when(serverProperties.getKmFrameworkPublishPath()).thenReturn("/publish");
            when(serverProperties.getMaxRetries()).thenReturn(0);
            when(serverProperties.getLearningServiceVMBaseUrl()).thenReturn("http://learning");
            when(serverProperties.getFrameworkRetireEndpointUrl()).thenReturn("/retire");

            // Master data does NOT contain org1 -> row processing fails validation.
            when(frameworkUtil.getMasterData(anyString())).thenReturn(new ArrayList<>());

            Map<String, Object> copyResult = new HashMap<>();
            copyResult.put(Constants.NODE_ID, "fw123");
            Map<String, Object> copyResp = new HashMap<>();
            copyResp.put(Constants.RESPONSE_CODE, Constants.OK);
            copyResp.put(Constants.RESULT, copyResult);
            when(outboundRequestHandler.fetchResultUsingPost(contains("/copy"), any(), any())).thenReturn(copyResp);

            Map<String, Object> publishResp = new HashMap<>();
            publishResp.put("responseCode", "OK");
            when(outboundRequestHandler.fetchResultUsingPost(contains("/publish"), any(), any())).thenReturn(publishResp);

            when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(okUploadResponse());

            HashMap<String, String> inputDataMap = new HashMap<>();
            inputDataMap.put(Constants.FILE_NAME, fileName);
            inputDataMap.put(Constants.FRAMEWORK_ID, "org1_master");
            inputDataMap.put(Constants.IDENTIFIER, "ident1");
            inputDataMap.put(Constants.CREATED_BY, "user1");

            invoke("processBulkHierarchyUpload", new Class[]{HashMap.class}, inputDataMap);

            ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
            verify(cassandraOperation).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
            assertEquals(Constants.FAILED_UPPERCASE, captor.getValue().get(Constants.STATUS));
            verify(outboundRequestHandler).fetchResultUsingDelete(anyString(), any(), anyMap());
        } finally {
            file.delete();
        }
    }

    private Map<String, Object> buildMasterOrg(String id, String name) {
        Map<String, Object> org = new HashMap<>();
        org.put(Constants.ID, id);
        org.put(Constants.ORG_NAME, name);
        return org;
    }

    // ---------------- updateAssociationsInFrameworkData (no-match branches) ----------------

    @Test
    @SuppressWarnings("unchecked")
    void updateAssociationsInFrameworkData_termsNull_doesNotThrow() throws Exception {
        Map<String, Object> category = new HashMap<>();
        category.put(Constants.NAME, "L1");
        List<Map<String, Object>> frameworkData = new ArrayList<>();
        frameworkData.add(category);
        List<Map<String, Object>> associations = Collections.singletonList(new HashMap<>());

        invoke("updateAssociationsInFrameworkData", new Class[]{List.class, String.class, String.class, List.class},
                frameworkData, "L1", "c1", associations);

        assertNull(category.get(Constants.TERMS));
    }

    @Test
    @SuppressWarnings("unchecked")
    void updateAssociationsInFrameworkData_noMatchingParentCode_doesNotUpdate() throws Exception {
        List<Map<String, Object>> frameworkData = buildFrameworkData();
        List<Map<String, Object>> associations = Collections.singletonList(new HashMap<>());

        invoke("updateAssociationsInFrameworkData", new Class[]{List.class, String.class, String.class, List.class},
                frameworkData, "L1", "nonMatchingCode", associations);

        Map<String, Object> category = frameworkData.get(0);
        List<Map<String, Object>> terms = (List<Map<String, Object>>) category.get(Constants.TERMS);
        assertNull(terms.get(0).get(Constants.ASSOCIATIONS));
    }

    // ---------------- processBulkHierarchyUpload (row-processing exception & blank-row skip) ----------------

    @Test
    void processBulkHierarchyUpload_rowProcessingThrows_marksRowFailedWithExceptionMessage() throws Exception {
        String fileName = "rowthrows-upload-" + System.nanoTime() + ".xlsx";
        File file = writeWorkbookToLocalBasePath(fileName, java.util.Arrays.asList("L1"), java.util.Arrays.asList("TestOrg<org1>"));
        try {
            when(serverProperties.getKnowledgeMS()).thenReturn("http://km");
            when(serverProperties.getFrameworkCopy()).thenReturn("/copy");
            when(serverProperties.getOrgHierarchyMasterFramework()).thenReturn("masterFw");
            when(serverProperties.getOrgHierarchyLevelCount()).thenReturn(1);
            when(serverProperties.getKmBaseHost()).thenReturn("http://km2");
            when(serverProperties.getKmFrameworkPublishPath()).thenReturn("/publish");
            when(serverProperties.getMaxRetries()).thenReturn(0);
            when(serverProperties.getLearningServiceVMBaseUrl()).thenReturn("http://learning");
            when(serverProperties.getFrameworkRetireEndpointUrl()).thenReturn("/retire");

            when(frameworkUtil.getMasterData(anyString())).thenThrow(new RuntimeException("boom"));

            Map<String, Object> copyResult = new HashMap<>();
            copyResult.put(Constants.NODE_ID, "fw123");
            Map<String, Object> copyResp = new HashMap<>();
            copyResp.put(Constants.RESPONSE_CODE, Constants.OK);
            copyResp.put(Constants.RESULT, copyResult);
            when(outboundRequestHandler.fetchResultUsingPost(contains("/copy"), any(), any())).thenReturn(copyResp);

            Map<String, Object> publishResp = new HashMap<>();
            publishResp.put("responseCode", "OK");
            when(outboundRequestHandler.fetchResultUsingPost(contains("/publish"), any(), any())).thenReturn(publishResp);

            when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(okUploadResponse());

            HashMap<String, String> inputDataMap = new HashMap<>();
            inputDataMap.put(Constants.FILE_NAME, fileName);
            inputDataMap.put(Constants.FRAMEWORK_ID, "org1_master");
            inputDataMap.put(Constants.IDENTIFIER, "ident1");
            inputDataMap.put(Constants.CREATED_BY, "user1");

            invoke("processBulkHierarchyUpload", new Class[]{HashMap.class}, inputDataMap);

            ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
            verify(cassandraOperation).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
            assertEquals(Constants.FAILED_UPPERCASE, captor.getValue().get(Constants.STATUS));
            assertEquals(1, captor.getValue().get(Constants.FAILED_RECORDS_COUNT));
        } finally {
            file.delete();
        }
    }

    @Test
    void processBulkHierarchyUpload_blankDataRow_isSkippedFromCounts() throws Exception {
        String fileName = "blankrow-upload-" + System.nanoTime() + ".xlsx";
        File file = new File(Constants.LOCAL_BASE_PATH + fileName);
        File parent = file.getParentFile();
        if (parent != null) {
            parent.mkdirs();
        }
        try (XSSFWorkbook wb = new XSSFWorkbook()) {
            Sheet sheet = wb.createSheet("Sheet1");
            Row header = sheet.createRow(0);
            header.createCell(0).setCellValue("L1");
            Row blankRow = sheet.createRow(1);
            blankRow.createCell(0).setCellType(CellType.BLANK);
            try (java.io.FileOutputStream fos = new java.io.FileOutputStream(file)) {
                wb.write(fos);
            }
        }
        try {
            when(serverProperties.getKnowledgeMS()).thenReturn("http://km");
            when(serverProperties.getFrameworkCopy()).thenReturn("/copy");
            when(serverProperties.getOrgHierarchyMasterFramework()).thenReturn("masterFw");
            when(serverProperties.getOrgHierarchyLevelCount()).thenReturn(1);
            when(serverProperties.getKmBaseHost()).thenReturn("http://km2");
            when(serverProperties.getKmFrameworkPublishPath()).thenReturn("/publish");
            when(serverProperties.getMaxRetries()).thenReturn(0);
            when(serverProperties.getLearningServiceVMBaseUrl()).thenReturn("http://learning");
            when(serverProperties.getFrameworkRetireEndpointUrl()).thenReturn("/retire");

            Map<String, Object> copyResult = new HashMap<>();
            copyResult.put(Constants.NODE_ID, "fw123");
            Map<String, Object> copyResp = new HashMap<>();
            copyResp.put(Constants.RESPONSE_CODE, Constants.OK);
            copyResp.put(Constants.RESULT, copyResult);
            when(outboundRequestHandler.fetchResultUsingPost(contains("/copy"), any(), any())).thenReturn(copyResp);

            Map<String, Object> publishResp = new HashMap<>();
            publishResp.put("responseCode", "OK");
            when(outboundRequestHandler.fetchResultUsingPost(contains("/publish"), any(), any())).thenReturn(publishResp);

            when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(okUploadResponse());

            HashMap<String, String> inputDataMap = new HashMap<>();
            inputDataMap.put(Constants.FILE_NAME, fileName);
            inputDataMap.put(Constants.FRAMEWORK_ID, "org1_master");
            inputDataMap.put(Constants.IDENTIFIER, "ident1");
            inputDataMap.put(Constants.CREATED_BY, "user1");

            invoke("processBulkHierarchyUpload", new Class[]{HashMap.class}, inputDataMap);

            verifyNoInteractions(frameworkUtil);
            ArgumentCaptor<Map> captor = ArgumentCaptor.forClass(Map.class);
            verify(cassandraOperation).updateRecord(anyString(), anyString(), captor.capture(), anyMap());
            assertEquals(0, captor.getValue().get(Constants.TOTAL_RECORDS));
        } finally {
            file.delete();
        }
    }

    // ---------------- uploadTheUpdatedFile ----------------

    @Test
    void uploadTheUpdatedFile_uploadFails_returnsFailedStatus() throws Exception {
        File tempFile = File.createTempFile("org-hierarchy-upload-", ".xlsx");
        try (XSSFWorkbook wb = new XSSFWorkbook()) {
            wb.createSheet("Sheet1");
            when(serverProperties.getOrgHierarchyBulkUploadContainerName()).thenReturn("container");
            when(serverProperties.getCloudContainerName()).thenReturn("cloud-container");
            SBApiResponse failedResponse = new SBApiResponse();
            failedResponse.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
            when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(failedResponse);

            String status = invoke("uploadTheUpdatedFile", new Class[]{File.class, XSSFWorkbook.class}, tempFile, wb);
            assertEquals(Constants.FAILED_UPPERCASE, status);
        } finally {
            tempFile.delete();
        }
    }

    @Test
    void uploadTheUpdatedFile_uploadSucceeds_returnsSuccessfulStatus() throws Exception {
        File tempFile = File.createTempFile("org-hierarchy-upload-", ".xlsx");
        try (XSSFWorkbook wb = new XSSFWorkbook()) {
            wb.createSheet("Sheet1");
            when(serverProperties.getOrgHierarchyBulkUploadContainerName()).thenReturn("container");
            when(serverProperties.getCloudContainerName()).thenReturn("cloud-container");
            when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(okUploadResponse());

            String status = invoke("uploadTheUpdatedFile", new Class[]{File.class, XSSFWorkbook.class}, tempFile, wb);
            assertEquals(Constants.SUCCESSFUL_UPPERCASE, status);
        } finally {
            tempFile.delete();
        }
    }

    // ---------------- processBulkHierarchyUpload (org update response branch) ----------------

    @Test
    @SuppressWarnings("unchecked")
    void processBulkHierarchyUpload_orgUpdateSucceeds_logsOrgUpdateResult() throws Exception {
        String fileName = "orgupdate-upload-" + System.nanoTime() + ".xlsx";
        File file = writeWorkbookToLocalBasePath(fileName, java.util.Arrays.asList("L1"), java.util.Arrays.asList("TestOrg<org1>"));
        try {
            when(serverProperties.getKnowledgeMS()).thenReturn("http://km");
            when(serverProperties.getFrameworkCopy()).thenReturn("/copy");
            when(serverProperties.getOrgHierarchyMasterFramework()).thenReturn("masterFw");
            when(serverProperties.getOrgHierarchyLevelCount()).thenReturn(1);
            when(serverProperties.getKmBaseHost()).thenReturn("http://km2");
            when(serverProperties.getKmFrameworkPublishPath()).thenReturn("/publish");
            when(serverProperties.getKmFrameworkTermCreatePath()).thenReturn("/term/create");
            when(serverProperties.getMaxRetries()).thenReturn(0);
            when(serverProperties.getLearningServiceVMBaseUrl()).thenReturn("http://learning");
            when(serverProperties.getFrameworkRetireEndpointUrl()).thenReturn("/retire");
            when(serverProperties.getSbUrl()).thenReturn("http://sb");
            when(serverProperties.getUpdateOrgPath()).thenReturn("/update-org");

            when(frameworkUtil.getMasterData(anyString())).thenReturn(
                    Collections.singletonList(buildMasterOrg("org1", "TestOrg")));

            Map<String, Object> copyResult = new HashMap<>();
            copyResult.put(Constants.NODE_ID, "fw123");
            Map<String, Object> copyResp = new HashMap<>();
            copyResp.put(Constants.RESPONSE_CODE, Constants.OK);
            copyResp.put(Constants.RESULT, copyResult);
            when(outboundRequestHandler.fetchResultUsingPost(contains("/copy"), any(), any())).thenReturn(copyResp);

            Map<String, Object> publishResp = new HashMap<>();
            publishResp.put("responseCode", "OK");
            when(outboundRequestHandler.fetchResultUsingPost(contains("/publish"), any(), any())).thenReturn(publishResp);

            Map<String, Object> termCreateResult = new HashMap<>();
            termCreateResult.put(Constants.NODE_ID, Collections.singletonList("node1"));
            Map<String, Object> termCreateResp = new HashMap<>();
            termCreateResp.put(Constants.RESPONSE_CODE, Constants.OK);
            termCreateResp.put(Constants.RESULT, termCreateResult);
            when(outboundRequestHandler.fetchResultUsingPost(contains("/term/create"), any(), any())).thenReturn(termCreateResp);

            when(storageService.uploadFile(any(File.class), anyString(), anyString())).thenReturn(okUploadResponse());

            Map<String, Object> orgUpdateResult = new HashMap<>();
            orgUpdateResult.put(Constants.RESPONSE, "org-updated");
            Map<String, Object> orgUpdateResp = new HashMap<>();
            orgUpdateResp.put(Constants.RESPONSE_CODE, Constants.OK);
            orgUpdateResp.put(Constants.RESULT, orgUpdateResult);
            when(outboundRequestHandler.fetchResultUsingPatch(anyString(), any(), any())).thenReturn(orgUpdateResp);

            HashMap<String, String> inputDataMap = new HashMap<>();
            inputDataMap.put(Constants.FILE_NAME, fileName);
            inputDataMap.put(Constants.FRAMEWORK_ID, "org1_master");
            inputDataMap.put(Constants.IDENTIFIER, "ident1");
            inputDataMap.put(Constants.CREATED_BY, "user1");

            invoke("processBulkHierarchyUpload", new Class[]{HashMap.class}, inputDataMap);

            verify(outboundRequestHandler).fetchResultUsingPatch(anyString(), any(), any());
            verify(outboundRequestHandler).fetchResultUsingDelete(anyString(), any(), anyMap());
        } finally {
            file.delete();
        }
    }
}
