package org.sunbird.walloffame.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.walloffame.entity.SlwMdoLeaderBoardEntity;
import org.sunbird.walloffame.entity.SlwMdoTopLearnerEntity;
import org.sunbird.walloffame.entity.UserLeaderboardEntity;
import org.sunbird.walloffame.repository.SlwMdoLeaderBoardRepository;
import org.sunbird.walloffame.repository.SlwMdoTopLearnerRepository;
import org.sunbird.walloffame.repository.UserLeaderboardRepository;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class WallOfFameServiceImplTest {

    @Mock private CassandraOperation cassandraOperation;
    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private CbExtServerProperties properties;
    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private UserLeaderboardRepository leaderboardRepository;
    @Mock private SlwMdoTopLearnerRepository slwMdoTopLearnerRepository;
    @Mock private SlwMdoLeaderBoardRepository slwMdoLeaderBoardRepository;

    private WallOfFameServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new WallOfFameServiceImpl();
        setField("cassandraOperation", cassandraOperation);
        setField("accessTokenValidator", accessTokenValidator);
        setField("properties", properties);
        setField("redisCacheMgr", redisCacheMgr);
        setField("objectMapper", new ObjectMapper());
        setField("leaderboardRepository", leaderboardRepository);
        setField("slwMdoTopLearnerRepository", slwMdoTopLearnerRepository);
        setField("slwMdoLeaderBoardRepository", slwMdoLeaderBoardRepository);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = WallOfFameServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    // ---------- fetchWallOfFameData ----------

    @Test
    void fetchWallOfFameData_returnsDataOnFirstTry() {
        List<Map<String, Object>> dptList = new ArrayList<>();
        Map<String, Object> entry = new HashMap<>();
        entry.put("org", "org1");
        dptList.add(entry);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.MDO_KARMA_POINTS), anyMap(), eq(null)))
                .thenReturn(dptList);

        Map<String, Object> result = service.fetchWallOfFameData();

        assertNotNull(result);
        assertEquals(dptList, result.get(Constants.MDO_LIST));
        assertNotNull(result.get(Constants.TITLE));
    }

    @Test
    void fetchWallOfFameData_retriesPreviousMonthsUntilDataFound() {
        List<Map<String, Object>> empty = new ArrayList<>();
        List<Map<String, Object>> dptList = new ArrayList<>();
        dptList.add(new HashMap<>());
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.MDO_KARMA_POINTS), anyMap(), eq(null)))
                .thenReturn(empty, empty, dptList);

        Map<String, Object> result = service.fetchWallOfFameData();

        assertEquals(dptList, result.get(Constants.MDO_LIST));
    }

    // ---------- learnerLeaderBoard ----------

    @Test
    void learnerLeaderBoard_blankRootOrgReturnsBadRequest() {
        SBApiResponse response = service.learnerLeaderBoard("", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ORG_ID_MISSING, response.getParams().getErrmsg());
    }

    @Test
    void learnerLeaderBoard_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.learnerLeaderBoard("rootOrg1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void learnerLeaderBoard_cacheHitReturnsCachedResult() throws Exception {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(properties.getRedisLeaderboardIndex()).thenReturn(1);
        String cachedJson = "[{\"userId\":\"user1\"}]";
        when(redisCacheMgr.getCacheFromUserInsightsRedis(anyString(), anyInt())).thenReturn(cachedJson);

        SBApiResponse response = service.learnerLeaderBoard("rootOrg1", "token");

        assertEquals(1, response.get(Constants.COUNT));
        List<?> result = (List<?>) response.get(Constants.RESULT);
        assertEquals(1, result.size());
    }

    @Test
    void learnerLeaderBoard_cacheMissNoRowFoundReturnsEmptyList() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(properties.getRedisLeaderboardIndex()).thenReturn(1);
        when(redisCacheMgr.getCacheFromUserInsightsRedis(anyString(), anyInt())).thenReturn(null);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_LEARNER_LEADER_BOARD_LOOK_UP), anyMap(), eq(null)))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.learnerLeaderBoard("rootOrg1", "token");

        assertEquals(0, response.get(Constants.COUNT));
    }

    @Test
    void learnerLeaderBoard_cacheMissWithResultCachesAndReturns() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(properties.getRedisLeaderboardIndex()).thenReturn(1);
        when(properties.getRedisLeaderboardTtl()).thenReturn(600);
        when(redisCacheMgr.getCacheFromUserInsightsRedis(anyString(), anyInt())).thenReturn(null);

        List<Map<String, Object>> rowNumRecords = new ArrayList<>();
        Map<String, Object> rowNumRecord = new HashMap<>();
        rowNumRecord.put(Constants.DB_COLUMN_ROW_NUM, 5);
        rowNumRecords.add(rowNumRecord);
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_LEARNER_LEADER_BOARD_LOOK_UP), anyMap(), eq(null)))
                .thenReturn(rowNumRecords);

        List<Map<String, Object>> result = new ArrayList<>();
        result.add(new HashMap<>());
        when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_LEARNER_LEADER_BOARD), anyMap(), eq(null)))
                .thenReturn(result);

        SBApiResponse response = service.learnerLeaderBoard("rootOrg1", "token");

        assertEquals(1, response.get(Constants.COUNT));
        verify(redisCacheMgr).putCacheToUserInsightsRedis(anyString(), eq(result), eq(600), eq(1));
    }

    @Test
    void learnerLeaderBoard_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("token service down"));

        SBApiResponse response = service.learnerLeaderBoard("rootOrg1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- fetchingTop10Learners ----------

    @Test
    void fetchingTop10Learners_blankOrgIdReturnsBadRequest() {
        SBApiResponse response = service.fetchingTop10Learners("", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ORG_ID_MISSING, response.getParams().getErrmsg());
    }

    @Test
    void fetchingTop10Learners_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.fetchingTop10Learners("org1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void fetchingTop10Learners_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        List<Map<String, Object>> result = Collections.singletonList(new HashMap<>());
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_TOP_10_LEARNER), anyMap(), eq(null)))
                .thenReturn(result);

        SBApiResponse response = service.fetchingTop10Learners("org1", "token");

        assertEquals(result, response.get(Constants.RESULT));
    }

    @Test
    void fetchingTop10Learners_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("boom"));

        SBApiResponse response = service.fetchingTop10Learners("org1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- getUserLeaderBoard ----------

    @Test
    void getUserLeaderBoard_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.getUserLeaderBoard("token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void getUserLeaderBoard_noDataFoundReturnsOkWithMessage() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(leaderboardRepository.findById("user1")).thenReturn(Optional.empty());

        SBApiResponse response = service.getUserLeaderBoard("token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.NO_DATA_FOUND_FOR_THE_USER, response.getParams().getErrmsg());
    }

    @Test
    void getUserLeaderBoard_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        UserLeaderboardEntity entity = new UserLeaderboardEntity();
        entity.setUserId("user1");
        entity.setRowNum(1);
        entity.setCount(10);
        entity.setDesignation("Developer");
        entity.setFullName("User One");
        entity.setLastCreditDate("2024-01-01");
        entity.setOrgId("org1");
        entity.setProfileImage("img.png");
        entity.setRank(1);
        entity.setTotalLearningHours("10");
        entity.setTotalPoints(100L);
        entity.setTotalBadges(5L);
        when(leaderboardRepository.findById("user1")).thenReturn(Optional.of(entity));

        SBApiResponse response = service.getUserLeaderBoard("token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        Map<String, Object> row = (Map<String, Object>) response.get(Constants.USER_LEADERBOARD);
        assertEquals("user1", row.get(Constants.USER_ID));
    }

    @Test
    void getUserLeaderBoard_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(leaderboardRepository.findById(anyString())).thenThrow(new RuntimeException("db error"));

        SBApiResponse response = service.getUserLeaderBoard("token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- getMdoLeaderBoard ----------

    @Test
    void getMdoLeaderBoard_noDataFoundReturnsOkWithMessage() {
        when(properties.getMdoLeaderBoardSizeList()).thenReturn(Collections.emptyList());
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.NLW_MDO_LEADERBOARD), anyMap(), eq(null)))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.getMdoLeaderBoard();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.NO_DATA_FOUND, response.getParams().getErrmsg());
    }

    @Test
    void getMdoLeaderBoard_success() {
        when(properties.getMdoLeaderBoardSizeList()).thenReturn(Collections.singletonList("10"));
        List<Map<String, Object>> result = Collections.singletonList(new HashMap<>());
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.NLW_MDO_LEADERBOARD), anyMap(), eq(null)))
                .thenReturn(result);

        SBApiResponse response = service.getMdoLeaderBoard();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(result, response.get(Constants.MDO_LEADERBOARD));
    }

    @Test
    void getMdoLeaderBoard_exceptionReturnsInternalServerError() {
        when(properties.getMdoLeaderBoardSizeList()).thenReturn(Collections.singletonList("10"));
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.NLW_MDO_LEADERBOARD), anyMap(), eq(null)))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.getMdoLeaderBoard();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------- getStateMdoLeaderBoard ----------

    private Map<String, Object> stateMdoRequest(String orgId) {
        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.MDOID, orgId);
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);
        return request;
    }

    @Test
    void getStateMdoLeaderBoard_noDataFoundSetsErrorMessage() {
        when(properties.getStateMdoLeaderBoardSizeList()).thenReturn(Collections.singletonList("10"));
        when(slwMdoLeaderBoardRepository.findByParentIdAndSizeIn(anyString(), anyList())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.getStateMdoLeaderBoard(stateMdoRequest("org1"));

        assertEquals(Constants.NO_DATA_FOUND, response.getParams().getErrmsg());
    }

    @Test
    void getStateMdoLeaderBoard_success() {
        when(properties.getStateMdoLeaderBoardSizeList()).thenReturn(Collections.singletonList("10"));
        SlwMdoLeaderBoardEntity entity = new SlwMdoLeaderBoardEntity();
        entity.setParentId("parent1");
        entity.setSize("10");
        entity.setRowNum(1);
        entity.setOrgId("org1");
        entity.setOrgName("Org One");
        entity.setTotalUsers(5L);
        entity.setTotalLearningHours(20L);
        when(slwMdoLeaderBoardRepository.findByParentIdAndSizeIn(anyString(), anyList()))
                .thenReturn(Collections.singletonList(entity));

        SBApiResponse response = service.getStateMdoLeaderBoard(stateMdoRequest("org1"));

        List<Map<String, Object>> mdoLeaderBoard = (List<Map<String, Object>>) response.get(Constants.MDO_LEADERBOARD);
        assertEquals(1, mdoLeaderBoard.size());
        assertEquals("org1", mdoLeaderBoard.get(0).get(Constants.MDO_LEADERBOARD_ORG_ID));
    }

    @Test
    void getStateMdoLeaderBoard_exceptionReturnsInternalServerError() {
        when(properties.getStateMdoLeaderBoardSizeList()).thenReturn(Collections.singletonList("10"));
        when(slwMdoLeaderBoardRepository.findByParentIdAndSizeIn(anyString(), anyList()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.getStateMdoLeaderBoard(stateMdoRequest("org1"));

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- fetchingStateTop10Learners ----------

    @Test
    void fetchingStateTop10Learners_blankStateOrgIdReturnsBadRequest() {
        SBApiResponse response = service.fetchingStateTop10Learners("", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ORG_ID_MISSING, response.getParams().getErrmsg());
    }

    @Test
    void fetchingStateTop10Learners_blankUserIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("");

        SBApiResponse response = service.fetchingStateTop10Learners("state1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ID_DOESNT_EXIST, response.getParams().getErrmsg());
    }

    @Test
    void fetchingStateTop10Learners_noLearnersSetsErrorMessageButStillReturnsEmptyResult() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(slwMdoTopLearnerRepository.findByOrgIdAndRowNumIn(anyString(), anyList())).thenReturn(new ArrayList<>());

        SBApiResponse response = service.fetchingStateTop10Learners("state1", "token");

        assertEquals(Constants.NO_DATA_FOUND, response.getParams().getErrmsg());
        List<?> result = (List<?>) response.get(Constants.RESULT);
        assertTrue(result.isEmpty());
    }

    @Test
    void fetchingStateTop10Learners_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        SlwMdoTopLearnerEntity learner = new SlwMdoTopLearnerEntity();
        learner.setOrgId("org1");
        learner.setRowNum(1);
        learner.setUserId("learner1");
        learner.setFullName("Learner One");
        learner.setDesignation("Dev");
        learner.setProfileImage("img.png");
        learner.setTotalPoints(50);
        learner.setOrgName("Org One");
        learner.setTotalLearningHours(15L);
        when(slwMdoTopLearnerRepository.findByOrgIdAndRowNumIn(anyString(), anyList()))
                .thenReturn(Collections.singletonList(learner));

        SBApiResponse response = service.fetchingStateTop10Learners("state1", "token");

        List<Map<String, Object>> result = (List<Map<String, Object>>) response.get(Constants.RESULT);
        assertEquals(1, result.size());
        assertEquals("learner1", result.get(0).get(Constants.USER_ID));
    }

    @Test
    void fetchingStateTop10Learners_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(slwMdoTopLearnerRepository.findByOrgIdAndRowNumIn(anyString(), anyList()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.fetchingStateTop10Learners("state1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }
}
