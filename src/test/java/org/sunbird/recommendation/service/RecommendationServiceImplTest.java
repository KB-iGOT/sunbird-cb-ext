package org.sunbird.recommendation.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.Constants;
import org.sunbird.recommendation.dto.RecommendationDto;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.when;

class RecommendationServiceImplTest {

    @Mock private CassandraOperation cassandraOperation;

    private RecommendationServiceImpl service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new RecommendationServiceImpl();
        service.cassandraOperation = cassandraOperation;
    }

    // ---------------- getRecommendations ----------------

    @Test
    void getRecommendations_blankUserId_returnsBadRequest() {
        SBApiResponse response = service.getRecommendations("");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void getRecommendations_noRecords_returnsDefaultResponse() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.getRecommendations("user1");

        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void getRecommendations_withRecords_returnsOkWithResult() {
        Map<String, Object> record = new HashMap<>();
        record.put(Constants.USER_ID_LOWER, "user1");
        record.put(Constants.COURSE_RECOMMENDATION, Arrays.asList("c1", "c2"));
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(Arrays.asList(record));

        SBApiResponse response = service.getRecommendations("user1");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(record, response.getResult());
    }

    @Test
    void getRecommendations_emptyRecordInList_isSkipped() {
        List<Map<String, Object>> records = new ArrayList<>();
        records.add(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(records);

        SBApiResponse response = service.getRecommendations("user1");

        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
    }

    @Test
    void getRecommendations_exceptionReturnsInternalServerError() {
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenThrow(new RuntimeException("db failure"));

        SBApiResponse response = service.getRecommendations("user1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("db failure", response.getParams().getErrmsg());
    }

    // ---------------- saveRecommendations ----------------

    @Test
    void saveRecommendations_blankUserId_returnsBadRequest() {
        RecommendationDto dto = new RecommendationDto("", Arrays.asList("c1"));

        SBApiResponse response = service.saveRecommendations(dto);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ID_COURSE_IDs_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void saveRecommendations_emptyCourseIds_returnsBadRequest() {
        RecommendationDto dto = new RecommendationDto("user1", new ArrayList<>());

        SBApiResponse response = service.saveRecommendations(dto);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void saveRecommendations_noExistingRecord_insertsNewRecord() {
        RecommendationDto dto = new RecommendationDto("user1", Arrays.asList("c1", "c2"));
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(insertResponse);

        SBApiResponse response = service.saveRecommendations(dto);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
    }

    @Test
    void saveRecommendations_existingRecord_mergesCourseIds() {
        RecommendationDto dto = new RecommendationDto("user1", Arrays.asList("c2", "c3"));

        Map<String, Object> existingRecord = new HashMap<>();
        existingRecord.put(Constants.COURSE_RECOMMENDATION, new ArrayList<>(Arrays.asList("c1", "c2")));
        existingRecord.put(Constants.CREATED_ON, "2024-01-01");
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(Arrays.asList(existingRecord));

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(insertResponse);

        SBApiResponse response = service.saveRecommendations(dto);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        @SuppressWarnings("unchecked")
        List<String> merged = (List<String>) response.getResult().get(Constants.COURSE_RECOMMENDATION);
        assertTrue(merged.containsAll(Arrays.asList("c1", "c2", "c3")));
    }

    @Test
    void saveRecommendations_insertFails_returnsInternalServerError() {
        RecommendationDto dto = new RecommendationDto("user1", Arrays.asList("c1"));
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.insertRecord(anyString(), anyString(), anyMap()))
                .thenReturn(insertResponse);

        SBApiResponse response = service.saveRecommendations(dto);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void saveRecommendations_exceptionReturnsInternalServerError() {
        RecommendationDto dto = new RecommendationDto("user1", Arrays.asList("c1"));
        when(cassandraOperation.getRecordsByProperties(anyString(), anyString(), anyMap(), isNull()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.saveRecommendations(dto);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("db down", response.getParams().getErrmsg());
    }
}
