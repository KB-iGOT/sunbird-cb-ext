package org.sunbird.insights.controller.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.PropertiesCache;
import org.sunbird.insights.entity.LearnerStatsEntity;
import org.sunbird.insights.repository.LearnerStatsRepository;
import org.sunbird.user.service.UserUtilityService;

import java.lang.reflect.Field;
import java.time.DayOfWeek;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class InsightsServiceImplTest {

    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private UserUtilityService userUtilityService;
    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private LearnerStatsRepository learnerStatsRepository;

    private CbExtServerProperties serverPropsMock;
    private InsightsServiceImpl service;
    private final ObjectMapper mapper = new ObjectMapper();

    private final List<String> touchedPropertyKeys = new ArrayList<>();
    private final Map<String, String> originalPropertyValues = new HashMap<>();

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        serverPropsMock = mock(CbExtServerProperties.class);
        service = new InsightsServiceImpl(serverPropsMock, redisCacheMgr, null, serverPropsMock,
                userUtilityService, accessTokenValidator, learnerStatsRepository);

        Map<String, List<String>> weekRangeFields = new HashMap<>();
        weekRangeFields.put(Constants.W4, Arrays.asList(Constants.W1, Constants.W2, Constants.W3, Constants.W4));
        weekRangeFields.put(Constants.W12, Arrays.asList(Constants.W1, Constants.W2));
        setField("weekRangeFields", weekRangeFields);

        Map<String, String> weekRangeCachePrefix = new HashMap<>();
        weekRangeCachePrefix.put(Constants.W4, Constants.USER_INSIGHTS_CACHE_KEY_PREFIX);
        weekRangeCachePrefix.put(Constants.W12, "chatbotInsights_");
        setField("weekRangeCachePrefix", weekRangeCachePrefix);

        Map<String, Integer> weekRangeCount = new HashMap<>();
        weekRangeCount.put(Constants.W4, 4);
        weekRangeCount.put(Constants.W12, 12);
        setField("weekRangeCount", weekRangeCount);

        when(serverPropsMock.getInsightsLabelCertificatesAcross()).thenReturn("Across certificates {0}");
        when(serverPropsMock.getInsightsLabelCertificatesYourDepartment()).thenReturn("Dept certificates {0}");
        when(serverPropsMock.getInsightsLabelLearningHoursYourDepartment()).thenReturn("Dept hours {0}");
        when(serverPropsMock.getInsightsLabelLearningHoursAcross()).thenReturn("Across hours {0}");
        when(serverPropsMock.getRedisInsightIndex()).thenReturn(1);
        when(serverPropsMock.getRedisUserInsightsIndex()).thenReturn(2);
        when(serverPropsMock.getRedisUserInsightsTtl()).thenReturn(600);
    }

    @AfterEach
    void tearDown() {
        for (String key : touchedPropertyKeys) {
            String original = originalPropertyValues.get(key);
            PropertiesCache.getInstance().saveConfigProperty(key, original == null ? "" : original);
        }
    }

    private void setField(String name, Object value) throws Exception {
        Field field = InsightsServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    @SuppressWarnings("unchecked")
    private <T> T getField(String name) throws Exception {
        Field field = InsightsServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        return (T) field.get(service);
    }

    private void setProperty(String key, String value) {
        if (!touchedPropertyKeys.contains(key)) {
            touchedPropertyKeys.add(key);
            originalPropertyValues.put(key, PropertiesCache.getInstance().readProperty(key));
        }
        PropertiesCache.getInstance().saveConfigProperty(key, value);
    }

    private Map<String, Object> buildInsightsRequestBody(List<String> organisations) {
        HashMap<String, Object> requestBody = new HashMap<>();
        HashMap<String, Object> request = new HashMap<>();
        HashMap<String, Object> filter = new HashMap<>();
        filter.put(Constants.ORGANISATIONS, new ArrayList<>(organisations));
        request.put(Constants.FILTERS, filter);
        requestBody.put(Constants.REQUEST, request);
        return requestBody;
    }

    // ---------- init ----------

    @Test
    void init_populatesWeekRangeMapsFromProperties() throws Exception {
        InsightsServiceImpl freshService = new InsightsServiceImpl(null, null, null, serverPropsMock, null, null, null);

        Map<String, String> weekRange = new HashMap<>();
        weekRange.put(Constants.W4, "w1,w2,w3,w4");
        when(serverPropsMock.getInsightsWeekRange()).thenReturn(weekRange);

        Map<String, String> cachePrefix = new HashMap<>();
        cachePrefix.put(Constants.W4, "prefix_");
        when(serverPropsMock.getInsightsWeekRangeCachePrefix()).thenReturn(cachePrefix);

        Map<String, String> count = new HashMap<>();
        count.put(Constants.W4, "4");
        when(serverPropsMock.getInsightsWeekRangeCount()).thenReturn(count);

        freshService.init();

        Field weekRangeFieldsField = InsightsServiceImpl.class.getDeclaredField("weekRangeFields");
        weekRangeFieldsField.setAccessible(true);
        Map<String, List<String>> result = (Map<String, List<String>>) weekRangeFieldsField.get(freshService);
        assertEquals(Arrays.asList("w1", "w2", "w3", "w4"), result.get(Constants.W4));
    }

    // ---------- insights ----------

    @Test
    void insights_cacheHit_returnsCachedClapsAndNudges() throws Exception {
        when(redisCacheMgr.hget(eq(Constants.INSIGHTS_LEARNING_HOURS_REDIS_KEY), anyInt(), any(String[].class)))
                .thenReturn(Arrays.asList("10.0", "20.0"));
        when(redisCacheMgr.hget(eq(Constants.INSIGHTS_CERTIFICATIONS_REDIS_KEY), anyInt(), any(String[].class)))
                .thenReturn(Arrays.asList("5", "15"));

        Map<String, Object> cached = new HashMap<>();
        cached.put(Constants.USER_ID, "u1");
        cached.put(Constants.TOTAL_CLAPS, 7);
        when(redisCacheMgr.getCacheFromUserInsightsRedis(anyString(), anyInt()))
                .thenReturn(mapper.writeValueAsString(cached));

        Map<String, Object> body = buildInsightsRequestBody(Collections.singletonList("org1"));

        SBApiResponse response = service.insights(body, "u1", Constants.W4);

        Map<String, Object> responseMap = (Map<String, Object>) response.getResult().get(Constants.RESPONSE);
        assertNotNull(responseMap);
        Map<String, Object> claps = (Map<String, Object>) responseMap.get(Constants.WEEKLY_CLAPS);
        assertEquals("u1", claps.get(Constants.USER_ID));
        assertNotNull(claps.get(Constants.START_DATE));
        assertNotNull(claps.get(Constants.END_DATE));

        List<Object> nudges = (List<Object>) responseMap.get(Constants.NUDGES);
        assertEquals(2, nudges.size());
        assertEquals(Constants.API_USER_INSIGHTS, response.getId());
    }

    @Test
    void insights_cacheMiss_fetchesFromPostgresAndCachesResult() throws Exception {
        when(redisCacheMgr.hget(anyString(), anyInt(), any(String[].class))).thenReturn(new ArrayList<>());
        when(redisCacheMgr.getCacheFromUserInsightsRedis(anyString(), anyInt())).thenReturn(null);

        LearnerStatsEntity entity = new LearnerStatsEntity();
        entity.setUserId("u1");
        entity.setTotalClaps(42);
        entity.setW1("5");
        entity.setW2("not-json-text");
        entity.setW3("7");
        entity.setW4("9");
        when(learnerStatsRepository.findById("u1")).thenReturn(Optional.of(entity));

        Map<String, Object> body = buildInsightsRequestBody(new ArrayList<>());

        SBApiResponse response = service.insights(body, "u1", Constants.W12);

        Map<String, Object> responseMap = (Map<String, Object>) response.getResult().get(Constants.RESPONSE);
        Map<String, Object> claps = (Map<String, Object>) responseMap.get(Constants.WEEKLY_CLAPS);
        assertEquals("u1", claps.get(Constants.USER_ID));
        assertEquals(42, claps.get(Constants.TOTAL_CLAPS));
        assertNotNull(claps.get(Constants.W1));
        assertEquals("not-json-text", claps.get(Constants.W2));
        assertEquals(Constants.API_CHATBOT_INSIGHTS, response.getId());

        verify(redisCacheMgr).putCacheToUserInsightsRedis(anyString(), anyMap(), eq(600), eq(2));
    }

    @Test
    void insights_cacheMissNoStatsFound_stillBuildsResponse() throws Exception {
        when(redisCacheMgr.hget(anyString(), anyInt(), any(String[].class))).thenReturn(null);
        when(redisCacheMgr.getCacheFromUserInsightsRedis(anyString(), anyInt())).thenReturn("");
        when(learnerStatsRepository.findById("u2")).thenReturn(Optional.empty());

        Map<String, Object> body = new HashMap<>();

        SBApiResponse response = service.insights(body, "u2", "unknownRange");

        Map<String, Object> responseMap = (Map<String, Object>) response.getResult().get(Constants.RESPONSE);
        Map<String, Object> claps = (Map<String, Object>) responseMap.get(Constants.WEEKLY_CLAPS);
        assertNotNull(claps.get(Constants.START_DATE));
        List<Object> nudges = (List<Object>) responseMap.get(Constants.NUDGES);
        assertEquals(0, nudges.size());
    }

    // ---------- populateIfNudgeExist ----------

    @Test
    @SuppressWarnings("unchecked")
    void populateIfNudgeExist_coversPositiveNegativeAndSkippedLabelBranches() {
        ArrayList<Object> nudges = new ArrayList<>();
        List<String> organizations = Collections.singletonList("across");
        List<String> data = Arrays.asList("10.0", "20.0", "0.0", "0.0", "", "5.0");
        String[] labels = {"Dept {0}", "Across {0}"};

        service.populateIfNudgeExist(data, nudges, Constants.INSIGHTS_TYPE_CERTIFICATE, organizations, labels);

        assertEquals(3, nudges.size());
        Map<String, Object> first = (Map<String, Object>) nudges.get(0);
        assertEquals(Constants.POSITIVE, first.get(Constants.GROWTH));
        assertEquals("across", first.get(Constants.ORG));
        assertTrue(((String) first.get(Constants.LABEL)).contains("Across"));

        Map<String, Object> second = (Map<String, Object>) nudges.get(1);
        assertEquals(Constants.NEGATIVE, second.get(Constants.GROWTH));
        assertFalse(second.containsKey(Constants.LABEL));
        assertFalse(second.containsKey(Constants.ORG));

        Map<String, Object> third = (Map<String, Object>) nudges.get(2);
        assertEquals(Constants.POSITIVE, third.get(Constants.GROWTH));
        assertFalse(third.containsKey(Constants.LABEL));
    }

    @Test
    @SuppressWarnings("unchecked")
    void populateIfNudgeExist_nonAcrossOrgUsesDepartmentLabel() {
        ArrayList<Object> nudges = new ArrayList<>();
        List<String> organizations = Collections.singletonList("org1");
        List<String> data = Arrays.asList("10.0", "30.0");
        String[] labels = {"Dept {0}", "Across {0}"};

        service.populateIfNudgeExist(data, nudges, Constants.INSIGHTS_TYPE_LEARNING_HOURS, organizations, labels);

        Map<String, Object> nudge = (Map<String, Object>) nudges.get(0);
        assertTrue(((String) nudge.get(Constants.LABEL)).contains("Dept"));
        assertEquals("org1", nudge.get(Constants.ORG));
        assertEquals(Constants.INSIGHTS_TYPE_LEARNING_HOURS, nudge.get(Constants.TYPE));
    }

    // ---------- populateDate / roundToTwoDecimals ----------

    @Test
    void populateDate_returnsSundayEndDateAndConsistentStartDate() {
        LocalDate[] range = service.populateDate(4);
        assertEquals(DayOfWeek.SUNDAY, range[1].getDayOfWeek());
        assertEquals(range[1].minusWeeks(4).plusDays(1), range[0]);
        assertFalse(range[0].isAfter(range[1]));
    }

    @Test
    void roundToTwoDecimals_roundsHalfUp() {
        assertEquals(12.35, InsightsServiceImpl.roundToTwoDecimals(12.3456));
        assertEquals(0.0, InsightsServiceImpl.roundToTwoDecimals(0.0));
    }

    // ---------- readInsightsForOrganisation ----------

    @Test
    void readInsightsForOrganisation_missingRequestReturnsBadRequest() {
        SBApiResponse response = service.readInsightsForOrganisation(new HashMap<>(), "u1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void readInsightsForOrganisation_missingFilterReturnsBadRequest() {
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, new HashMap<String, Object>());

        SBApiResponse response = service.readInsightsForOrganisation(requestBody, "u1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void readInsightsForOrganisation_missingOrganizationsReturnsBadRequest() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.FILTERS, new HashMap<String, Object>());
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.readInsightsForOrganisation(requestBody, "u1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void readInsightsForOrganisation_blankPropertyMappingReturnsBadRequest() {
        when(serverPropsMock.getInsightsMappingKey()).thenReturn(new HashMap<>());
        setProperty(Constants.ORGANISATION + Constants.INSIGHT_FIELD_KEY, "");

        Map<String, Object> filter = new HashMap<>();
        filter.put(Constants.ORGANISATIONS, new ArrayList<>(Collections.singletonList("org1")));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.FILTERS, filter);
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.readInsightsForOrganisation(requestBody, "u1");
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void readInsightsForOrganisation_successBuildsNudgeData() throws Exception {
        when(serverPropsMock.getInsightsMappingKey()).thenReturn(new HashMap<>());

        Map<String, String> insideFields = new HashMap<>();
        insideFields.put("hoursLabel", "icon.png");
        setProperty(Constants.ORGANISATION + Constants.INSIGHT_FIELD_KEY, mapper.writeValueAsString(insideFields));

        Map<String, String> redisKeyMapping = new HashMap<>();
        redisKeyMapping.put("hoursLabel", "redisKeyForHours");
        setProperty(Constants.ORGANISATION + Constants.INSIGHT_REDIS_KEY_MAPPING, mapper.writeValueAsString(redisKeyMapping));

        Map<String, String> cssProps = new HashMap<>();
        cssProps.put("color", "blue");
        setProperty(Constants.ORGANISATION + Constants.INSIGHT_PROPERTY_FIELDS, mapper.writeValueAsString(cssProps));

        when(redisCacheMgr.hget(eq("redisKeyForHours"), anyInt(), eq("org1"))).thenReturn(Collections.singletonList("123"));

        Map<String, Object> filter = new HashMap<>();
        filter.put(Constants.ORGANISATIONS, new ArrayList<>(Collections.singletonList("org1")));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.FILTERS, filter);
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.readInsightsForOrganisation(requestBody, "u1");

        assertNull(response.getParams().getErrmsg());
        Map<String, Object> responseMap = (Map<String, Object>) response.getResult().get(Constants.RESPONSE);
        List<Object> orgDataList = (List<Object>) responseMap.get(Constants.NUDGES);
        assertEquals(1, orgDataList.size());
        Map<String, Object> orgMap = (Map<String, Object>) orgDataList.get(0);
        assertEquals("org1", orgMap.get(Constants.ORG_ID));
    }

    @Test
    void readInsightsForOrganisation_invalidJsonPropertyReturnsInternalServerError() {
        when(serverPropsMock.getInsightsMappingKey()).thenReturn(new HashMap<>());
        setProperty(Constants.ORGANISATION + Constants.INSIGHT_FIELD_KEY, "{not-valid-json");
        setProperty(Constants.ORGANISATION + Constants.INSIGHT_REDIS_KEY_MAPPING, "{\"a\":\"b\"}");
        setProperty(Constants.ORGANISATION + Constants.INSIGHT_PROPERTY_FIELDS, "{\"a\":\"b\"}");

        Map<String, Object> filter = new HashMap<>();
        filter.put(Constants.ORGANISATIONS, new ArrayList<>(Collections.singletonList("org1")));
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.FILTERS, filter);
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.readInsightsForOrganisation(requestBody, "u1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertNotNull(response.getParams().getErrmsg());
    }

    // ---------- populateNudgeForMicroSite ----------

    @Test
    void populateNudgeForMicroSite_dataPresentPopulatesFields() {
        when(redisCacheMgr.hget(eq("redisKey1"), anyInt(), eq("org1"))).thenReturn(Collections.singletonList("99"));
        Map<String, String> cssFields = new HashMap<>();
        cssFields.put("color", "red");
        Map<String, Object> nudgesData = new HashMap<>();

        service.populateNudgeForMicroSite("Hours", "org1", cssFields, "redisKey1", nudgesData);

        assertEquals("Hours", nudgesData.get(Constants.LABEL));
        assertEquals("99", nudgesData.get(Constants.VALUE));
        assertEquals("red", nudgesData.get("color"));
    }

    @Test
    void populateNudgeForMicroSite_noDataLeavesMapUnchanged() {
        when(redisCacheMgr.hget(eq("redisKey1"), anyInt(), eq("org1"))).thenReturn(new ArrayList<>());
        Map<String, Object> nudgesData = new HashMap<>();

        service.populateNudgeForMicroSite("Hours", "org1", new HashMap<>(), "redisKey1", nudgesData);

        assertTrue(nudgesData.isEmpty());
    }

    // ---------- fetchNationalLearningData ----------

    @Test
    void fetchNationalLearningData_success() throws Exception {
        Map<String, String> redisKeyMapping = new HashMap<>();
        redisKeyMapping.put("Label1", "redisKey1");
        when(serverPropsMock.getNationalLearningInsightsRedisKeyMapping()).thenReturn(mapper.writeValueAsString(redisKeyMapping));

        Map<String, String> fieldIcons = new HashMap<>();
        fieldIcons.put("Label1", "icon1.png");
        when(serverPropsMock.getNationalLearningInsightsFields()).thenReturn(mapper.writeValueAsString(fieldIcons));

        Map<String, Object> uiProps = new HashMap<>();
        uiProps.put("color", "green");
        when(serverPropsMock.getNationalLearningInsightsPropertyFields()).thenReturn(mapper.writeValueAsString(uiProps));

        when(redisCacheMgr.getCacheFromDataRedish(eq("redisKey1"), anyInt())).thenReturn("42");

        SBApiResponse response = service.fetchNationalLearningData();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        List<Object> dataList = (List<Object>) response.getResult().get(Constants.DATA);
        assertEquals(1, dataList.size());
        Map<String, Object> entry = (Map<String, Object>) dataList.get(0);
        assertEquals("42", entry.get(Constants.VALUE));
        assertEquals("green", entry.get("color"));
    }

    @Test
    void fetchNationalLearningData_invalidJsonReturnsInternalServerError() {
        when(serverPropsMock.getNationalLearningInsightsRedisKeyMapping()).thenReturn("{invalid");

        SBApiResponse response = service.fetchNationalLearningData();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- fetchStateLearningData ----------

    @Test
    void fetchStateLearningData_success() throws Exception {
        Map<String, String> redisKeyMapping = new HashMap<>();
        redisKeyMapping.put("Label1", "redisKey1");
        when(serverPropsMock.getStateLearningInsightsRedisKeyMapping()).thenReturn(mapper.writeValueAsString(redisKeyMapping));

        Map<String, String> fieldIcons = new HashMap<>();
        fieldIcons.put("Label1", "icon1.png");
        when(serverPropsMock.getNationalLearningInsightsFields()).thenReturn(mapper.writeValueAsString(fieldIcons));

        Map<String, Object> uiProps = new HashMap<>();
        uiProps.put("color", "blue");
        when(serverPropsMock.getNationalLearningInsightsPropertyFields()).thenReturn(mapper.writeValueAsString(uiProps));

        when(redisCacheMgr.getHashedCacheFromDataRedis(eq("redisKey1"), anyInt(), eq("org1"))).thenReturn("100");

        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.MDOID, "org1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        SBApiResponse response = service.fetchStateLearningData(request);

        List<Object> dataList = (List<Object>) response.getResult().get(Constants.DATA);
        assertEquals(1, dataList.size());
        Map<String, Object> entry = (Map<String, Object>) dataList.get(0);
        assertEquals("100", entry.get(Constants.VALUE));
    }

    @Test
    void fetchStateLearningData_invalidJsonReturnsInternalServerError() {
        when(serverPropsMock.getStateLearningInsightsRedisKeyMapping()).thenReturn("{invalid");

        Map<String, Object> requestData = new HashMap<>();
        requestData.put(Constants.MDOID, "org1");
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, requestData);

        SBApiResponse response = service.fetchStateLearningData(request);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- getCourseRecommendationsByDesignation ----------

    private Map<String, Object> userDataWithDesignation(String designation, String orgId) {
        Map<String, Object> userData = new HashMap<>();
        if (orgId != null) {
            userData.put(Constants.ROOT_ORG_ID, orgId);
        }
        Map<String, Object> profileDetails = new HashMap<>();
        List<Map<String, Object>> professionalDetails = new ArrayList<>();
        Map<String, Object> entry = new HashMap<>();
        if (designation != null) {
            entry.put(Constants.DESIGNATION, designation);
        }
        professionalDetails.add(entry);
        profileDetails.put("professionalDetails", professionalDetails);
        userData.put(Constants.PROFILE_DETAILS, profileDetails);
        return userData;
    }

    @Test
    void getCourseRecommendationsByDesignation_invalidTokenReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(null);

        SBApiResponse response = service.getCourseRecommendationsByDesignation("badtoken");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void getCourseRecommendationsByDesignation_missingProfileDetailsReturnsEarly() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(userUtilityService.getUsersReadData("user1", null, null)).thenReturn(new HashMap<>());

        SBApiResponse response = service.getCourseRecommendationsByDesignation("token");

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void getCourseRecommendationsByDesignation_missingOrgIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(userUtilityService.getUsersReadData("user1", null, null))
                .thenReturn(userDataWithDesignation("Manager", null));

        SBApiResponse response = service.getCourseRecommendationsByDesignation("token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void getCourseRecommendationsByDesignation_noRecommendationsFound() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(userUtilityService.getUsersReadData("user1", null, null))
                .thenReturn(userDataWithDesignation("Manager", "org1"));
        when(serverPropsMock.getCourseRecommendationsByDesignationKey()).thenReturn("recKey");
        when(redisCacheMgr.hget(eq("recKey"), anyInt(), eq("org1_MANAGER"))).thenReturn(new ArrayList<>());

        SBApiResponse response = service.getCourseRecommendationsByDesignation("token");

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("No recommendations courses found", response.get(Constants.MESSAGE));
    }

    @Test
    void getCourseRecommendationsByDesignation_success() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(userUtilityService.getUsersReadData("user1", null, null))
                .thenReturn(userDataWithDesignation("Manager", "org1"));
        when(serverPropsMock.getCourseRecommendationsByDesignationKey()).thenReturn("recKey");
        when(redisCacheMgr.hget(eq("recKey"), anyInt(), eq("org1_MANAGER")))
                .thenReturn(Collections.singletonList("course1,course2"));

        SBApiResponse response = service.getCourseRecommendationsByDesignation("token");

        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        assertEquals(Arrays.asList("course1", "course2"), response.get(Constants.COURSE_LIST));
    }

    @Test
    void getCourseRecommendationsByDesignation_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(userUtilityService.getUsersReadData("user1", null, null))
                .thenThrow(new RuntimeException("downstream failure"));

        SBApiResponse response = service.getCourseRecommendationsByDesignation("token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- getCourseRecommendationsByDesignationV2 ----------

    @Test
    void getCourseRecommendationsByDesignationV2_missingOrgIdReturnsBadRequest() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(userUtilityService.getUsersReadData("user1", null, null)).thenReturn(new HashMap<>());

        SBApiResponse response = service.getCourseRecommendationsByDesignationV2("token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void getCourseRecommendationsByDesignationV2_success() {
        Map<String, Object> userData = new HashMap<>();
        userData.put(Constants.ROOT_ORG_ID, "org1");
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(userUtilityService.getUsersReadData("user1", null, null)).thenReturn(userData);
        when(serverPropsMock.getCourseRecommendationsByDesignationKey()).thenReturn("recKey");
        when(redisCacheMgr.hget(eq("recKey"), anyInt(), eq("org1")))
                .thenReturn(Collections.singletonList("course1,course2"));

        SBApiResponse response = service.getCourseRecommendationsByDesignationV2("token");

        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        assertEquals(Arrays.asList("course1", "course2"), response.get(Constants.COURSE_LIST));
    }

    @Test
    void getCourseRecommendationsByDesignationV2_noRecommendationsFound() {
        Map<String, Object> userData = new HashMap<>();
        userData.put(Constants.ROOT_ORG_ID, "org1");
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        when(userUtilityService.getUsersReadData("user1", null, null)).thenReturn(userData);
        when(serverPropsMock.getCourseRecommendationsByDesignationKey()).thenReturn("recKey");
        when(redisCacheMgr.hget(eq("recKey"), anyInt(), eq("org1"))).thenReturn(new ArrayList<>());

        SBApiResponse response = service.getCourseRecommendationsByDesignationV2("token");

        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void getCourseRecommendationsByDesignationV2_exceptionReturnsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("token issue"));

        SBApiResponse response = service.getCourseRecommendationsByDesignationV2("token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- landingPageMatrix ----------

    @Test
    void landingPageMatrix_success() throws Exception {
        Map<String, String> mapping = new HashMap<>();
        mapping.put("label1", "redisKey1");
        when(serverPropsMock.getLandingPageInsightsRedisKeyMapping()).thenReturn(mapper.writeValueAsString(mapping));
        when(redisCacheMgr.getCacheFromDataRedish(eq("redisKey1"), anyInt())).thenReturn("55");

        SBApiResponse response = service.landingPageMatrix();

        Map<String, Object> data = (Map<String, Object>) response.getResult().get(Constants.DATA);
        assertEquals("55", data.get("label1"));
    }

    @Test
    void landingPageMatrix_redisExceptionResultsInNullValue() throws Exception {
        Map<String, String> mapping = new HashMap<>();
        mapping.put("label1", "redisKey1");
        when(serverPropsMock.getLandingPageInsightsRedisKeyMapping()).thenReturn(mapper.writeValueAsString(mapping));
        when(redisCacheMgr.getCacheFromDataRedish(eq("redisKey1"), anyInt())).thenThrow(new RuntimeException("redis down"));

        SBApiResponse response = service.landingPageMatrix();

        Map<String, Object> data = (Map<String, Object>) response.getResult().get(Constants.DATA);
        assertNull(data.get("label1"));
        assertTrue(data.containsKey("label1"));
    }

    @Test
    void landingPageMatrix_invalidJsonReturnsInternalServerError() {
        when(serverPropsMock.getLandingPageInsightsRedisKeyMapping()).thenReturn("{invalid");

        SBApiResponse response = service.landingPageMatrix();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void landingPageMatrix_redisCacheMissLeavesNullValueWithoutException() throws Exception {
        Map<String, String> mapping = new HashMap<>();
        mapping.put("label1", "redisKey1");
        when(serverPropsMock.getLandingPageInsightsRedisKeyMapping()).thenReturn(mapper.writeValueAsString(mapping));
        when(redisCacheMgr.getCacheFromDataRedish(eq("redisKey1"), anyInt())).thenReturn(null);

        SBApiResponse response = service.landingPageMatrix();

        Map<String, Object> data = (Map<String, Object>) response.getResult().get(Constants.DATA);
        assertTrue(data.containsKey("label1"));
        assertNull(data.get("label1"));
    }

    // ---------- additional branch coverage via reflection ----------

    private Object invokePrivate(String methodName, Class<?>[] paramTypes, Object... args) throws Exception {
        java.lang.reflect.Method method = InsightsServiceImpl.class.getDeclaredMethod(methodName, paramTypes);
        method.setAccessible(true);
        return method.invoke(service, args);
    }

    @Test
    void validateUserInfo_missingDesignation_returnsDesignationMissing() throws Exception {
        SBApiResponse response = new SBApiResponse();

        Object result = invokePrivate("validateUserInfo",
                new Class<?>[]{String.class, SBApiResponse.class, String.class}, "org1", response, null);

        assertEquals("Designation is Missing", result);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void getCourseRecommendationsByDesignation_emptyProfessionalDetailsListReturnsEarly() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> userData = new HashMap<>();
        userData.put(Constants.ROOT_ORG_ID, "org1");
        Map<String, Object> profileDetails = new HashMap<>();
        profileDetails.put("professionalDetails", new ArrayList<>());
        userData.put(Constants.PROFILE_DETAILS, profileDetails);
        when(userUtilityService.getUsersReadData("user1", null, null)).thenReturn(userData);

        SBApiResponse response = service.getCourseRecommendationsByDesignation("token");

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void getCourseRecommendationsByDesignation_professionalDetailsNotAnArrayReturnsEarly() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> userData = new HashMap<>();
        userData.put(Constants.ROOT_ORG_ID, "org1");
        Map<String, Object> profileDetails = new HashMap<>();
        // A single-field object (not a JSON array) so size() != 0 but indexed get(0) yields null.
        profileDetails.put("professionalDetails", Collections.singletonMap("foo", "bar"));
        userData.put(Constants.PROFILE_DETAILS, profileDetails);
        when(userUtilityService.getUsersReadData("user1", null, null)).thenReturn(userData);

        SBApiResponse response = service.getCourseRecommendationsByDesignation("token");

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void getCourseRecommendationsByDesignation_missingDesignationFieldReturnsEarly() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn("user1");
        Map<String, Object> userData = userDataWithDesignation(null, "org1");
        when(userUtilityService.getUsersReadData("user1", null, null)).thenReturn(userData);

        SBApiResponse response = service.getCourseRecommendationsByDesignation("token");

        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void readInsightsForOrganisation_emptyOrganizationsListReturnsBadRequest() {
        Map<String, Object> filter = new HashMap<>();
        filter.put(Constants.ORGANISATIONS, new ArrayList<>());
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.FILTERS, filter);
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, request);

        SBApiResponse response = service.readInsightsForOrganisation(requestBody, "u1");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("Organization is Required", response.get(Constants.MESSAGE));
    }

    @Test
    void insights_userInsightsRedisMalformedJson_fallsBackToPostgres() throws Exception {
        when(redisCacheMgr.hget(anyString(), anyInt(), any(String[].class))).thenReturn(new ArrayList<>());
        when(redisCacheMgr.getCacheFromUserInsightsRedis(anyString(), anyInt())).thenReturn("{not-valid-json");

        LearnerStatsEntity entity = new LearnerStatsEntity();
        entity.setUserId("u1");
        entity.setTotalClaps(1);
        when(learnerStatsRepository.findById("u1")).thenReturn(Optional.of(entity));

        Map<String, Object> body = buildInsightsRequestBody(new ArrayList<>());

        SBApiResponse response = service.insights(body, "u1", Constants.W4);

        Map<String, Object> responseMap = (Map<String, Object>) response.getResult().get(Constants.RESPONSE);
        Map<String, Object> claps = (Map<String, Object>) responseMap.get(Constants.WEEKLY_CLAPS);
        assertEquals("u1", claps.get(Constants.USER_ID));
    }
}
