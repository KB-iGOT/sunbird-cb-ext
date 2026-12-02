package org.sunbird.org.util;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class FrameworkUtilTest {

    @Mock
    private RedisCacheMgr redisCacheMgr;
    @Mock
    private CbExtServerProperties serverProperties;
    @Mock
    private OutboundRequestHandlerServiceImpl outboundRequestHandler;

    private FrameworkUtil frameworkUtil;
    private XSSFWorkbook workbook;
    private Sheet sheet;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        frameworkUtil = new FrameworkUtil();
        setField("redisCacheMgr", redisCacheMgr);
        setField("objectMapper", new ObjectMapper());
        setField("serverProperties", serverProperties);
        setField("outboundRequestHandler", outboundRequestHandler);

        when(serverProperties.getSbApiKey()).thenReturn("api-key");
        when(serverProperties.getLearnerServiceHost()).thenReturn("http://learner");
        when(serverProperties.getOrgSearchUrl()).thenReturn("/org/search");
        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmFrameWorkPath()).thenReturn("/framework");
        when(serverProperties.getOrgSearchLimit()).thenReturn(100);
        when(serverProperties.getRedisMasterDataReadTimeOut()).thenReturn(600);

        workbook = new XSSFWorkbook();
        sheet = workbook.createSheet("sheet1");
    }

    @AfterEach
    void tearDown() throws Exception {
        workbook.close();
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = FrameworkUtil.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(frameworkUtil, value);
    }

    // ---------- getMasterData ----------

    @Test
    void getMasterData_cachedNonEmptyValue_returnsDeserializedListWithoutApiCall() throws Exception {
        when(redisCacheMgr.getCache("org_master_data_org1")).thenReturn("[{\"id\":\"1\",\"orgName\":\"Org One\"}]");

        List<Map<String, Object>> result = frameworkUtil.getMasterData("org1");

        assertNotNull(result);
        assertEquals(1, result.size());
        assertEquals("Org One", result.get(0).get("orgName"));
        org.mockito.Mockito.verifyNoInteractions(outboundRequestHandler);
    }

    @Test
    void getMasterData_emptyCache_fetchesFromApiAndCaches() throws Exception {
        when(redisCacheMgr.getCache("org_master_data_org1")).thenReturn("");

        Map<String, Object> content = new HashMap<>();
        List<Map<String, Object>> contentList = new ArrayList<>();
        contentList.add(content);
        Map<String, Object> responseMap = new HashMap<>();
        responseMap.put(Constants.CONTENT, contentList);
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE, responseMap);
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESULT, result);

        when(outboundRequestHandler.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(apiResponse);

        List<Map<String, Object>> masterData = frameworkUtil.getMasterData("org1");

        assertEquals(contentList, masterData);
        verify(redisCacheMgr).putCache("org_master_data_org1", contentList, 600);
    }

    @Test
    void getMasterData_blankLikeCacheVariants_triggerApiCall() throws Exception {
        for (String cacheVal : Arrays.asList("[]", "{}", "null")) {
            when(redisCacheMgr.getCache("org_master_data_org2")).thenReturn(cacheVal);
            when(outboundRequestHandler.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(new HashMap<>());

            List<Map<String, Object>> result = frameworkUtil.getMasterData("org2");

            assertNotNull(result);
            assertTrue(result.isEmpty());
        }
    }

    @Test
    void getMasterData_apiReturnsEmptyResponse_returnsEmptyList() throws Exception {
        when(redisCacheMgr.getCache("org_master_data_org3")).thenReturn(null);
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(new HashMap<>());

        List<Map<String, Object>> result = frameworkUtil.getMasterData("org3");

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    // ---------- populateOrgDesignationMaster ----------

    @Test
    void populateOrgDesignationMaster_withData_writesRows() throws Exception {
        when(redisCacheMgr.getCache("org_master_data_org1")).thenReturn("[{\"id\":\"1\",\"orgName\":\"Org One\"}]");

        frameworkUtil.populateOrgDesignationMaster(sheet, "org1");

        Row row = sheet.getRow(1);
        assertNotNull(row);
        assertEquals("1", row.getCell(0).getStringCellValue());
        assertEquals("Org One", row.getCell(1).getStringCellValue());
        assertEquals("Org One<1>", row.getCell(2).getStringCellValue());
    }

    @Test
    void populateOrgDesignationMaster_withNoData_writesNoDataRow() throws Exception {
        when(redisCacheMgr.getCache("org_master_data_org-empty")).thenReturn(null);
        when(outboundRequestHandler.fetchResultUsingPost(anyString(), anyMap(), anyMap())).thenReturn(new HashMap<>());

        frameworkUtil.populateOrgDesignationMaster(sheet, "org-empty");

        Row row = sheet.getRow(1);
        assertNotNull(row);
        assertTrue(row.getCell(0).getStringCellValue().contains("No data found"));
    }

    // ---------- traverseByCategory ----------

    @Test
    void traverseByCategory_leafNodeWithOrgId_writesRowWithOrgIdSuffix() {
        List<Map<String, Object>> categoryList = new ArrayList<>();
        categoryList.add(new HashMap<>());

        Map<String, Object> node = new HashMap<>();
        node.put(Constants.NAME, "Leaf");
        Map<String, Object> additionalProps = new HashMap<>();
        additionalProps.put(Constants.ORG_ID, "org9");
        node.put(Constants.ADDITIONAL_PROPERTIES, additionalProps);

        int[] rowIndex = {1};
        frameworkUtil.traverseByCategory(sheet, categoryList, 0, node, new ArrayList<>(), rowIndex);

        Row row = sheet.getRow(1);
        assertNotNull(row);
        assertEquals("Leaf<org9>", row.getCell(0).getStringCellValue());
        assertEquals(2, rowIndex[0]);
    }

    @Test
    void traverseByCategory_withAssociations_recursesIntoChild() {
        List<Map<String, Object>> categoryList = new ArrayList<>();
        categoryList.add(new HashMap<>());
        Map<String, Object> level2 = new HashMap<>();
        level2.put("terms", new ArrayList<Map<String, Object>>());
        categoryList.add(level2);

        Map<String, Object> childNode = new HashMap<>();
        childNode.put(Constants.NAME, "Child");
        childNode.put("identifier", "child-1");

        List<Map<String, Object>> associations = new ArrayList<>();
        associations.add(childNode);

        Map<String, Object> rootNode = new HashMap<>();
        rootNode.put(Constants.NAME, "Root");
        rootNode.put("associations", associations);

        int[] rowIndex = {1};
        frameworkUtil.traverseByCategory(sheet, categoryList, 0, rootNode, new ArrayList<>(), rowIndex);

        Row row = sheet.getRow(1);
        assertNotNull(row);
        assertEquals("Root", row.getCell(0).getStringCellValue());
        assertEquals("Child", row.getCell(1).getStringCellValue());
        assertEquals(2, rowIndex[0]);
    }

    // ---------- populateDataFromFrameworkTerm ----------

    @Test
    void populateDataFromFrameworkTerm_success_returnsCategories() throws Exception {
        List<Map<String, Object>> categories = new ArrayList<>();
        categories.add(new HashMap<>());
        Map<String, Object> frameworkObject = new HashMap<>();
        frameworkObject.put(Constants.CATEGORIES, categories);
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.FRAMEWORK, frameworkObject);
        Map<String, Object> apiResponse = new HashMap<>();
        apiResponse.put(Constants.RESULT, result);

        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(apiResponse);

        List<Map<String, Object>> response = frameworkUtil.populateDataFromFrameworkTerm("fw1");

        assertEquals(categories, response);
    }

    @Test
    void populateDataFromFrameworkTerm_emptyResponse_returnsNull() throws Exception {
        when(outboundRequestHandler.fetchUsingGetWithHeaders(anyString(), anyMap())).thenReturn(new HashMap<>());

        List<Map<String, Object>> response = frameworkUtil.populateDataFromFrameworkTerm("fw1");

        assertNull(response);
    }
}
