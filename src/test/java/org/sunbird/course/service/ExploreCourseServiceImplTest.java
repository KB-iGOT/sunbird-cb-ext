package org.sunbird.course.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.exception.ApplicationLogicError;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ExploreCourseServiceImplTest {

    @Mock private CassandraOperation cassandraOperation;
    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private CbExtServerProperties serverProperties;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private AccessTokenValidator accessTokenValidator;

    private ExploreCourseServiceImpl service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new ExploreCourseServiceImpl(cassandraOperation, redisCacheMgr, serverProperties,
                outboundRequestHandlerService, accessTokenValidator);

        when(serverProperties.getKmBaseHost()).thenReturn("http://km");
        when(serverProperties.getKmBaseContentSearch()).thenReturn("/contentsearch");
        when(serverProperties.getKmCompositeSearchFields()).thenReturn(new ArrayList<>());
    }

    private Map<String, Object> course(String identifier, int seqNo) {
        Map<String, Object> course = new HashMap<>();
        course.put(Constants.IDENTIFIER, identifier);
        course.put(Constants.SEQ_NO, seqNo);
        return course;
    }

    private Map<String, Object> searchResponseOk(List<Map<String, Object>> contentList) {
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.CONTENT, contentList);
        Map<String, Object> response = new HashMap<>();
        response.put(Constants.RESPONSE_CODE, Constants.OK);
        response.put(Constants.RESULT, result);
        return response;
    }

    // ---------------- getExploreCourseListWithToken ----------------

    @Test
    void getExploreCourseListWithToken_blankUserId_returnsUnauthorized() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("");

        SBApiResponse response = service.getExploreCourseListWithToken("token");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void getExploreCourseListWithToken_validUser_delegatesToGetExploreCourseList() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("user1");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.getExploreCourseListWithToken("token");

        assertNotNull(response);
    }

    // ---------------- getExploreCourseList ----------------

    @Test
    void getExploreCourseList_emptyCourseList_returnsOkEmptyResult() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(searchResponseOk(new ArrayList<>()));

        SBApiResponse response = service.getExploreCourseList();

        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void getExploreCourseList_withCourses_sortsBySeqNoAndIdentifier() {
        List<Map<String, Object>> courseList = new ArrayList<>();
        courseList.add(course("id2", 2));
        courseList.add(course("id1", 1));
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(courseList);

        Map<String, Object> content1 = new HashMap<>();
        content1.put(Constants.IDENTIFIER, "id1");
        Map<String, Object> content2 = new HashMap<>();
        content2.put(Constants.IDENTIFIER, "id2");
        List<Map<String, Object>> contentList = new ArrayList<>();
        contentList.add(content2);
        contentList.add(content1);

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(searchResponseOk(contentList));

        SBApiResponse response = service.getExploreCourseList();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        Map<String, Object> result = response.getResult();
        List<?> sortedContent = (List<?>) result.get(Constants.CONTENT);
        assertEquals(2, sortedContent.size());
        assertEquals("id1", ((Map<?, ?>) sortedContent.get(0)).get(Constants.IDENTIFIER));
    }

    @Test
    void getExploreCourseList_searchResponseNotOk_returnsInternalServerError() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        Map<String, Object> badResponse = new HashMap<>();
        badResponse.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(badResponse);

        SBApiResponse response = service.getExploreCourseList();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void getExploreCourseList_exceptionDuringSearch_returnsInternalServerError() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenThrow(new RuntimeException("outbound failure"));

        SBApiResponse response = service.getExploreCourseList();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------------- refreshCache ----------------

    @Test
    void refreshCache_deletesCacheAndReturnsCourseList() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(searchResponseOk(new ArrayList<>()));

        SBApiResponse response = service.refreshCache();

        verify(redisCacheMgr).deleteKeyByName(Constants.PUBLIC_COURSE_LIST);
        assertEquals(Constants.API_REFRESH_EXPLORE_COURSE_DETAIL, response.getId());
    }

    // ---------------- getExploreCourseListV2 ----------------

    @Test
    void getExploreCourseListV2_noIdentifiers_returnsInternalServerError() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.getExploreCourseListV2();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("Contents are not configured in Database.", response.getParams().getErrmsg());
    }

    @Test
    void getExploreCourseListV2_withCourses_sortsByPrimaryCategory() {
        List<Map<String, Object>> courseList = new ArrayList<>();
        courseList.add(course("id1", 1));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(courseList);

        Map<String, Object> content1 = new HashMap<>();
        content1.put(Constants.IDENTIFIER, "id1");
        content1.put(Constants.PRIMARY_CATEGORY, "Course");
        List<Map<String, Object>> contentList = new ArrayList<>();
        contentList.add(content1);

        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(searchResponseOk(contentList));

        SBApiResponse response = service.getExploreCourseListV2();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<?> sortedContent = (List<?>) response.getResult().get(Constants.CONTENT);
        assertEquals(1, sortedContent.size());
    }

    @Test
    void getExploreCourseListV2_searchResponseNotOk_returnsInternalServerError() {
        List<Map<String, Object>> courseList = new ArrayList<>();
        courseList.add(course("id1", 1));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(courseList);
        Map<String, Object> badResponse = new HashMap<>();
        badResponse.put(Constants.RESPONSE_CODE, "CLIENT_ERROR");
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenReturn(badResponse);

        SBApiResponse response = service.getExploreCourseListV2();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void getExploreCourseListV2_outboundThrowsApplicationLogicError_returnsInternalServerError() {
        List<Map<String, Object>> courseList = new ArrayList<>();
        courseList.add(course("id1", 1));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(courseList);
        when(outboundRequestHandlerService.fetchResultUsingPost(anyString(), any(), anyMap()))
                .thenThrow(new ApplicationLogicError("search failure"));

        SBApiResponse response = service.getExploreCourseListV2();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------------- upsertExploreCourse ----------------

    @Test
    void upsertExploreCourse_emptyModel_returnsBadRequest() {
        Map<String, Object> requestObj = new HashMap<>();
        requestObj.put(Constants.REQUEST, new HashMap<>());

        SBApiResponse response = service.upsertExploreCourse(requestObj);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void upsertExploreCourse_missingDataKey_returnsBadRequest() {
        Map<String, Object> masterData = new HashMap<>();
        masterData.put("someKey", "someValue");
        Map<String, Object> requestObj = new HashMap<>();
        requestObj.put(Constants.REQUEST, masterData);

        SBApiResponse response = service.upsertExploreCourse(requestObj);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void upsertExploreCourse_updatesExistingRecord_success() {
        Map<String, Object> item = new HashMap<>();
        item.put(Constants.IDENTIFIER, "id1");
        item.put(Constants.SEQUENCE_NO, 5);
        List<Map<String, Object>> dataList = new ArrayList<>();
        dataList.add(item);
        Map<String, Object> masterData = new HashMap<>();
        masterData.put(Constants.DATA, dataList);
        Map<String, Object> requestObj = new HashMap<>();
        requestObj.put(Constants.REQUEST, masterData);

        List<Map<String, Object>> existing = new ArrayList<>();
        existing.add(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(existing);

        Map<String, Object> updateResponse = new HashMap<>();
        updateResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(updateResponse);

        SBApiResponse response = service.upsertExploreCourse(requestObj);

        assertEquals(Constants.CREATED, response.getResult().get(Constants.STATUS));
    }

    @Test
    void upsertExploreCourse_updateFails_returnsBadRequest() {
        Map<String, Object> item = new HashMap<>();
        item.put(Constants.IDENTIFIER, "id1");
        item.put(Constants.SEQUENCE_NO, 5);
        List<Map<String, Object>> dataList = new ArrayList<>();
        dataList.add(item);
        Map<String, Object> masterData = new HashMap<>();
        masterData.put(Constants.DATA, dataList);
        Map<String, Object> requestObj = new HashMap<>();
        requestObj.put(Constants.REQUEST, masterData);

        List<Map<String, Object>> existing = new ArrayList<>();
        existing.add(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(existing);

        Map<String, Object> updateResponse = new HashMap<>();
        updateResponse.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.updateRecord(anyString(), anyString(), anyMap(), anyMap()))
                .thenReturn(updateResponse);

        SBApiResponse response = service.upsertExploreCourse(requestObj);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void upsertExploreCourse_insertsNewRecord_success() {
        Map<String, Object> item = new HashMap<>();
        item.put(Constants.IDENTIFIER, "id2");
        item.put(Constants.SEQUENCE_NO, 1);
        List<Map<String, Object>> dataList = new ArrayList<>();
        dataList.add(item);
        Map<String, Object> masterData = new HashMap<>();
        masterData.put(Constants.DATA, dataList);
        Map<String, Object> requestObj = new HashMap<>();
        requestObj.put(Constants.REQUEST, masterData);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(insertResponse);

        SBApiResponse response = service.upsertExploreCourse(requestObj);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.CREATED, response.getResult().get(Constants.STATUS));
    }

    @Test
    void upsertExploreCourse_insertFails_returnsBadRequest() {
        Map<String, Object> item = new HashMap<>();
        item.put(Constants.IDENTIFIER, "id2");
        item.put(Constants.SEQUENCE_NO, 1);
        List<Map<String, Object>> dataList = new ArrayList<>();
        dataList.add(item);
        Map<String, Object> masterData = new HashMap<>();
        masterData.put(Constants.DATA, dataList);
        Map<String, Object> requestObj = new HashMap<>();
        requestObj.put(Constants.REQUEST, masterData);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(insertResponse);

        SBApiResponse response = service.upsertExploreCourse(requestObj);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void upsertExploreCourse_exceptionDuringProcessing_returnsBadRequest() {
        Map<String, Object> item = new HashMap<>();
        item.put(Constants.IDENTIFIER, "id1");
        item.put(Constants.SEQUENCE_NO, 1);
        List<Map<String, Object>> dataList = new ArrayList<>();
        dataList.add(item);
        Map<String, Object> masterData = new HashMap<>();
        masterData.put(Constants.DATA, dataList);
        Map<String, Object> requestObj = new HashMap<>();
        requestObj.put(Constants.REQUEST, masterData);

        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), anyList()))
                .thenThrow(new RuntimeException("db failure"));

        SBApiResponse response = service.upsertExploreCourse(requestObj);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void upsertExploreCourse_itemNotAMap_returnsBadRequest() {
        List<Object> dataList = new ArrayList<>();
        dataList.add("invalidItem");
        Map<String, Object> masterData = new HashMap<>();
        masterData.put(Constants.DATA, dataList);
        Map<String, Object> requestObj = new HashMap<>();
        requestObj.put(Constants.REQUEST, masterData);

        SBApiResponse response = service.upsertExploreCourse(requestObj);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertNotNull(response.getParams().getErrmsg());
    }

    @Test
    void upsertExploreCourse_itemMissingIdentifierAndSeqNo_returnsBadRequest() {
        Map<String, Object> item = new HashMap<>();
        item.put("someOtherKey", "value");
        List<Map<String, Object>> dataList = new ArrayList<>();
        dataList.add(item);
        Map<String, Object> masterData = new HashMap<>();
        masterData.put(Constants.DATA, dataList);
        Map<String, Object> requestObj = new HashMap<>();
        requestObj.put(Constants.REQUEST, masterData);

        SBApiResponse response = service.upsertExploreCourse(requestObj);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertNotNull(response.getParams().getErrmsg());
    }

    // ---------------- deleteExploreCourse ----------------

    @Test
    void deleteExploreCourse_existingRecord_success() {
        List<Map<String, Object>> existing = new ArrayList<>();
        existing.add(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(existing);

        SBApiResponse response = service.deleteExploreCourse("id1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        assertEquals(Constants.DELETED, response.getResult().get(Constants.STATUS));
    }

    @Test
    void deleteExploreCourse_notFound_returnsBadRequest() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.deleteExploreCourse("id1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void deleteExploreCourse_exceptionReturnsInternalServerError() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.deleteExploreCourse("id1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }
}
