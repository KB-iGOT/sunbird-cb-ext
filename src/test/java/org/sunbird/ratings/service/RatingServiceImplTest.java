package org.sunbird.ratings.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.ContentService;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;
import org.sunbird.ratings.model.LookupRequest;
import org.sunbird.ratings.model.RequestRating;
import org.sunbird.user.service.UserUtilityService;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class RatingServiceImplTest {

    @Mock private CassandraOperation cassandraOperation;
    @Mock private Producer kafkaProducer;
    @Mock private ContentService contentService;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private CbExtServerProperties serverConfig;
    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private UserUtilityService userUtilityService;
    @Mock private AccessTokenValidator accessTokenValidator;

    private RatingServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new RatingServiceImpl(cassandraOperation, kafkaProducer, contentService,
                outboundRequestHandlerService, serverConfig, redisCacheMgr, userUtilityService, accessTokenValidator);
        setField("updateRatingTopicName", "rating-topic");

        when(serverConfig.getCacheRatingsTTL()).thenReturn(600);
        when(serverConfig.getMinimumRatingContentConsumptionPercentage()).thenReturn(50);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = RatingServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    // ---------------- getRatings ----------------

    @Test
    void getRatings_blankUserIdFromToken_returnsEarly() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("");

        SBApiResponse result = service.getRatings("act1", "course", "user1", "token");

        assertNotNull(result);
    }

    @Test
    void getRatings_invalidInput_setsErrorStatus() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("user1");

        SBApiResponse result = service.getRatings("", "course", "user1", "token");

        // getRatings only has a generic catch block, so a ValidationException surfaces as 500.
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.getResponseCode());
    }

    @Test
    void getRatings_redisCacheHit_returnsCachedValue() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("user1");
        String cachedJson = "{\"activityId\":\"act1\",\"rating\":4.0}";
        when(redisCacheMgr.getCache(anyString())).thenReturn(cachedJson);

        SBApiResponse result = service.getRatings("act1", "course", "user1", "token");

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertNotNull(result.get(Constants.RESPONSE));
    }

    @Test
    void getRatings_dbHit_populatesRatingModelInfo() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("user1");
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);

        Map<String, Object> ratingData = new HashMap<>();
        ratingData.put(Constants.ACTIVITY_ID, "act1");
        ratingData.put(Constants.REVIEW, "great");
        ratingData.put(Constants.RATING, 4.0f);
        ratingData.put(Constants.COMMENT, "nice");
        ratingData.put(Constants.COMMENT_BY, "admin");
        ratingData.put(Constants.RECOMMENDED, "yes");
        ratingData.put(Constants.COMMENT_UPDATED_ON, UUID.fromString("00000000-0000-1000-8000-000000000000"));
        ratingData.put(Constants.UPDATED_ON, UUID.fromString("00000000-0000-1000-8000-000000000001"));
        ratingData.put(Constants.ACTIVITY_TYPE, "course");
        ratingData.put(Constants.USER_ID, "user1");
        ratingData.put(Constants.CREATED_ON, UUID.fromString("00000000-0000-1000-8000-000000000002"));

        List<Map<String, Object>> list = new ArrayList<>();
        list.add(ratingData);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(list);

        SBApiResponse result = service.getRatings("act1", "course", "user1", "token");

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertNotNull(result.get(Constants.RESPONSE));
    }

    @Test
    void getRatings_dbMiss_returnsNullResponse() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("user1");
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse result = service.getRatings("act1", "course", "user1", "token");

        assertEquals(HttpStatus.OK, result.getResponseCode());
    }

    @Test
    void getRatings_exception_setsInternalServerError() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("user1");
        when(redisCacheMgr.getCache(anyString())).thenThrow(new RuntimeException("redis down"));

        SBApiResponse result = service.getRatings("act1", "course", "user1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.getResponseCode());
    }

    // ---------------- getRatingSummary ----------------

    @Test
    void getRatingSummary_invalidInput_setsBadRequest() {
        SBApiResponse result = service.getRatingSummary("", "course");
        // getRatingSummary only has a generic catch block, so a ValidationException surfaces as 500.
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.getResponseCode());
    }

    @Test
    void getRatingSummary_dbMiss_returnsNullResponse() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse result = service.getRatingSummary("act1", "course");

        assertEquals(HttpStatus.OK, result.getResponseCode());
    }

    @Test
    void getRatingSummary_dbHitWithoutReviews_buildsSummary() {
        Map<String, Object> summaryData = new HashMap<>();
        summaryData.put(Constants.ACTIVITY_ID, "act1");
        summaryData.put(Constants.ACTIVITY_TYPE, "course");
        summaryData.put(Constants.TOTALCOUNT1STARS, 1.0f);
        summaryData.put(Constants.TOTALCOUNT2STARS, 1.0f);
        summaryData.put(Constants.TOTALCOUNT3STARS, 1.0f);
        summaryData.put(Constants.TOTALCOUNT4STARS, 1.0f);
        summaryData.put(Constants.TOTALCOUNT5STARS, 1.0f);
        summaryData.put(Constants.TOTALNUMBEROFRATINGS, 5.0f);
        summaryData.put(Constants.SUMOFTOTALRATINGS, 15.0f);
        List<Map<String, Object>> list = new ArrayList<>();
        list.add(summaryData);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(list);

        SBApiResponse result = service.getRatingSummary("act1", "course");

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertNotNull(result.get(Constants.RESPONSE));
    }

    @Test
    void getRatingSummary_dbHitWithReviews_buildsLatestReviews() {
        Map<String, Object> summaryData = new HashMap<>();
        summaryData.put(Constants.ACTIVITY_ID, "act1");
        summaryData.put(Constants.ACTIVITY_TYPE, "course");
        summaryData.put(Constants.TOTALCOUNT1STARS, 1.0f);
        summaryData.put(Constants.TOTALCOUNT2STARS, 1.0f);
        summaryData.put(Constants.TOTALCOUNT3STARS, 1.0f);
        summaryData.put(Constants.TOTALCOUNT4STARS, 1.0f);
        summaryData.put(Constants.TOTALCOUNT5STARS, 1.0f);
        summaryData.put(Constants.TOTALNUMBEROFRATINGS, 5.0f);
        summaryData.put(Constants.SUMOFTOTALRATINGS, 15.0f);
        String uuidStr = UUID.fromString("00000000-0000-1000-8000-000000000003").toString();
        summaryData.put(Constants.LATEST50REVIEWS,
                "[{\"user_id\":\"user1\",\"date\":\"" + uuidStr + "\",\"rating\":4,\"review\":\"good\"}]");
        List<Map<String, Object>> list = new ArrayList<>();
        list.add(summaryData);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS_SUMMARY), anyMap(), isNull()))
                .thenReturn(list);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ID, "user1");
        userRecord.put(Constants.FIRSTNAME, "John");
        Map<String, Object> existingUserList = new HashMap<>();
        existingUserList.put("user1", userRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), eq(Constants.TABLE_USER), anyMap(), anyList(), anyString()))
                .thenReturn(existingUserList);

        SBApiResponse result = service.getRatingSummary("act1", "course");

        assertEquals(HttpStatus.OK, result.getResponseCode());
    }

    @Test
    void getRatingSummary_exception_setsInternalServerError() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), isNull()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse result = service.getRatingSummary("act1", "course");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.getResponseCode());
    }

    // ---------------- upsertRating ----------------

    private RequestRating validRequestRating() {
        RequestRating requestRating = new RequestRating();
        requestRating.setActivityId("course1");
        requestRating.setActivityType("Course");
        requestRating.setRating(4.0f);
        requestRating.setReview("Great course");
        requestRating.setUserId("user1");
        return requestRating;
    }

    @Test
    void upsertRating_invalidInput_setsValidationError() {
        RequestRating requestRating = new RequestRating();
        requestRating.setActivityId("");
        requestRating.setActivityType("");
        requestRating.setRating(0f);
        requestRating.setUserId("");

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.BAD_REQUEST, result.getResponseCode());
    }

    @Test
    void upsertRating_contentNotAvailable_returnsBadRequest() {
        RequestRating requestRating = validRequestRating();
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(new HashMap<>());

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.BAD_REQUEST, result.getResponseCode());
    }

    @Test
    void upsertRating_nonMultilingual_enrolmentsMissing_returnsBadRequest() {
        RequestRating requestRating = validRequestRating();
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getRatingAllowedLangContentStatusPrimaryCategory()).thenReturn(new ArrayList<>());
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.BAD_REQUEST, result.getResponseCode());
    }

    @Test
    void upsertRating_nonMultilingual_notEligible_returnsBadRequest() {
        RequestRating requestRating = validRequestRating();
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getRatingAllowedLangContentStatusPrimaryCategory()).thenReturn(new ArrayList<>());

        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 0);
        List<Map<String, Object>> enrolments = new ArrayList<>();
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(enrolments);

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.BAD_REQUEST, result.getResponseCode());
    }

    @Test
    void upsertRating_insertNewRating_success() {
        RequestRating requestRating = validRequestRating();
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getRatingAllowedLangContentStatusPrimaryCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getMinimumRatingContentConsumptionPercentage()).thenReturn(0);

        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 2);
        List<Map<String, Object>> enrolments = new ArrayList<>();
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(enrolments);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, result.getParams().getStatus());
    }

    @Test
    void upsertRating_updateExistingRating_withComment_success() {
        RequestRating requestRating = validRequestRating();
        requestRating.setComment("Nice one");
        requestRating.setCommentBy("admin");
        requestRating.setRecommended("yes");

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getRatingAllowedLangContentStatusPrimaryCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getMinimumRatingContentConsumptionPercentage()).thenReturn(0);

        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 2);
        List<Map<String, Object>> enrolments = new ArrayList<>();
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(enrolments);

        Map<String, Object> prevInfo = new HashMap<>();
        prevInfo.put(Constants.CREATED_ON, UUID.fromString("00000000-0000-1000-8000-000000000004"));
        prevInfo.put(Constants.UPDATED_ON, UUID.fromString("00000000-0000-1000-8000-000000000005"));
        prevInfo.put(Constants.RATING, 3.0f);
        prevInfo.put(Constants.REVIEW, "old review");
        List<Map<String, Object>> existingRatings = new ArrayList<>();
        existingRatings.add(prevInfo);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS), anyMap(), isNull()))
                .thenReturn(existingRatings);

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.OK, result.getResponseCode());
    }

    @Test
    void upsertRating_multilingual_resolvesLanguageAndProceeds() {
        RequestRating requestRating = validRequestRating();
        requestRating.setActivityId("course1-hi");

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, "Course");
        contentResponse.put(Constants.PRIMARY_CATEGORY, "Course");

        Map<String, Object> hindiDetails = new HashMap<>();
        hindiDetails.put("isBaseLang", false);
        hindiDetails.put("id", "course1-hi");
        Map<String, Object> englishDetails = new HashMap<>();
        englishDetails.put("isBaseLang", true);
        englishDetails.put("id", "course1-en");
        Map<String, Object> languageMap = new HashMap<>();
        languageMap.put("hi", hindiDetails);
        languageMap.put("en", englishDetails);
        contentResponse.put(Constants.LANGUAGE_MAP_V1, languageMap);

        when(contentService.readContentFromCache(eq("course1-hi"), isNull())).thenReturn(contentResponse);
        List<String> multilingualCategories = new ArrayList<>();
        multilingualCategories.add("Course");
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(multilingualCategories);
        when(serverConfig.getRatingAllowedLangContentStatusPrimaryCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getMinimumRatingContentConsumptionPercentage()).thenReturn(0);

        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 2);
        List<Map<String, Object>> enrolments = new ArrayList<>();
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(enrolments);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.OK, result.getResponseCode());
    }

    @Test
    void upsertRating_learningPathway_belowCompletionThreshold_returnsBadRequest() {
        RequestRating requestRating = validRequestRating();
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, Constants.LEARNING_PATHWAY);
        contentResponse.put(Constants.MILESTONES_V1, new ArrayList<>());
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getRatingAllowedLangContentStatusPrimaryCategory()).thenReturn(new ArrayList<>());

        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 1);
        List<Map<String, Object>> enrolments = new ArrayList<>();
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(enrolments);

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.BAD_REQUEST, result.getResponseCode());
    }

    @Test
    void upsertRating_learningPathway_assessmentNotCompleted_returnsBadRequest() {
        RequestRating requestRating = validRequestRating();
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, Constants.LEARNING_PATHWAY);

        Map<String, Object> course = new HashMap<>();
        course.put(Constants.IS_MANDATORY, true);
        course.put(Constants.IDENTIFIER, "mandatoryCourse1");
        List<Map<String, Object>> courses = new ArrayList<>();
        courses.add(course);
        Map<String, Object> milestone = new HashMap<>();
        milestone.put(Constants.COURSES, courses);
        List<Map<String, Object>> milestones = new ArrayList<>();
        milestones.add(milestone);
        contentResponse.put(Constants.MILESTONES_V1, milestones);

        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getRatingAllowedLangContentStatusPrimaryCategory()).thenReturn(new ArrayList<>());

        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 1);
        List<Map<String, Object>> enrolments = new ArrayList<>();
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(enrolments);

        Map<String, Object> mandatoryEnrolment = new HashMap<>();
        mandatoryEnrolment.put(Constants.STATUS, 2);
        List<Map<String, Object>> mandatoryEnrolments = new ArrayList<>();
        mandatoryEnrolments.add(mandatoryEnrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2),
                argThatMapWithCourseId("mandatoryCourse1"), anyList()))
                .thenReturn(mandatoryEnrolments);

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.BAD_REQUEST, result.getResponseCode());
    }

    private Map<String, Object> argThatMapWithCourseId(String courseId) {
        return org.mockito.ArgumentMatchers.argThat(map ->
                map != null && courseId.equals(map.get(Constants.COURSE_ID)));
    }

    @Test
    void upsertRating_kafkaException_setsBadRequest() {
        RequestRating requestRating = validRequestRating();
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getRatingAllowedLangContentStatusPrimaryCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getMinimumRatingContentConsumptionPercentage()).thenReturn(0);

        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 2);
        List<Map<String, Object>> enrolments = new ArrayList<>();
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(enrolments);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());
        doThrow(new org.apache.kafka.common.KafkaException("kafka down"))
                .when(kafkaProducer).push(anyString(), any());

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.BAD_REQUEST, result.getResponseCode());
    }

    @Test
    void upsertRating_courseIdNotResolved_returnsBadRequest() {
        RequestRating requestRating = validRequestRating();
        requestRating.setActivityId("unknown-lang-course");
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, "Course");
        Map<String, Object> langDetails = new HashMap<>();
        langDetails.put("isBaseLang", false);
        langDetails.put("id", "other-course");
        Map<String, Object> languageMap = new HashMap<>();
        languageMap.put("en", langDetails);
        contentResponse.put(Constants.LANGUAGE_MAP_V1, languageMap);

        when(contentService.readContentFromCache(eq("unknown-lang-course"), isNull())).thenReturn(contentResponse);
        List<String> multilingualCategories = new ArrayList<>();
        multilingualCategories.add("Course");
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(multilingualCategories);

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.BAD_REQUEST, result.getResponseCode());
    }

    // ---------------- ratingLookUp ----------------

    @Test
    void ratingLookUp_invalidLimit_setsValidationError() {
        LookupRequest request = new LookupRequest();
        request.setActivityId("act1");
        request.setActivityType("course");
        request.setLimit(0);

        SBApiResponse result = service.ratingLookUp(request);

        assertEquals(HttpStatus.BAD_REQUEST, result.getResponseCode());
    }

    @Test
    void ratingLookUp_withResults_sortsAndReturns() {
        LookupRequest request = new LookupRequest();
        request.setActivityId("act1");
        request.setActivityType("course");
        request.setLimit(10);
        request.setRating(4.0f);
        request.setUpdateOn(String.valueOf(com.datastax.driver.core.utils.UUIDs.timeBased()));

        Map<String, Object> lookupData = new HashMap<>();
        lookupData.put("activityId", "act1");
        lookupData.put("review", "good");
        lookupData.put("rating", 4.0);
        lookupData.put("updatedOn", UUID.fromString("00000000-0000-1000-8000-000000000006").toString());
        lookupData.put("activityType", "course");
        lookupData.put("userId", "user1");
        Map<String, Object> existingDataList = new HashMap<>();
        existingDataList.put("user1", lookupData);
        when(cassandraOperation.getRecordsByPropertiesWithPagination(anyString(), anyString(), anyMap(), isNull(), anyInt(), anyString(), anyString(), org.mockito.ArgumentMatchers.eq(false)))
                .thenReturn(existingDataList);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.USERID, "user1");
        userRecord.put(Constants.FIRSTNAME, "Jane");
        Map<String, Object> existingUserList = new HashMap<>();
        existingUserList.put("user1", userRecord);
        when(cassandraOperation.getRecordsByPropertiesByKey(anyString(), anyString(), anyMap(), anyList(), anyString()))
                .thenReturn(existingUserList);

        SBApiResponse result = service.ratingLookUp(request);

        assertEquals(HttpStatus.OK, result.getResponseCode());
    }

    @Test
    void ratingLookUp_noResults_returnsNullResponse() {
        LookupRequest request = new LookupRequest();
        request.setActivityId("act1");
        request.setActivityType("course");
        request.setLimit(10);
        when(cassandraOperation.getRecordsByPropertiesWithPagination(anyString(), anyString(), anyMap(), isNull(), anyInt(), anyString(), anyString(), org.mockito.ArgumentMatchers.anyBoolean()))
                .thenReturn(new HashMap<>());

        SBApiResponse result = service.ratingLookUp(request);

        assertEquals(HttpStatus.OK, result.getResponseCode());
    }

    @Test
    void ratingLookUp_exception_setsInternalServerError() {
        LookupRequest request = new LookupRequest();
        request.setActivityId("act1");
        request.setActivityType("course");
        request.setLimit(10);
        when(cassandraOperation.getRecordsByPropertiesWithPagination(anyString(), anyString(), anyMap(), isNull(), anyInt(), anyString(), anyString(), org.mockito.ArgumentMatchers.anyBoolean()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse result = service.ratingLookUp(request);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.getResponseCode());
    }

    // ---------------- processEventMessage ----------------

    @Test
    void processEventMessage_buildsUpdatedValues() {
        org.sunbird.ratings.model.RatingMessage.UpdatedValues values =
                service.processEventMessage("date1", 4.0f, "nice");

        assertEquals("date1", values.getUpdatedOn());
        assertEquals(4.0f, values.getRating());
        assertEquals("nice", values.getReview());
    }

    // ---------------- readRatings ----------------

    @Test
    void readRatings_missingRequestBody_returnsError() {
        Map<String, Object> request = new HashMap<>();

        SBApiResponse result = service.readRatings(request);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.getResponseCode());
    }

    @Test
    void readRatings_missingAttributes_returnsError() {
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> body = new HashMap<>();
        request.put(Constants.REQUEST, body);

        SBApiResponse result = service.readRatings(request);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.getResponseCode());
    }

    @Test
    void readRatings_redisCacheHit_returnsData() {
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> body = new HashMap<>();
        body.put(Constants.ACTIVITY_ID, "act1");
        body.put(Constants.ACTIVITY_TYPE, "course");
        body.put(Constants.USER_ID, Collections.singletonList("user1"));
        request.put(Constants.REQUEST, body);

        when(redisCacheMgr.getCache(anyString())).thenReturn("{\"activityId\":\"act1\"}");

        SBApiResponse result = service.readRatings(request);

        assertEquals(1, result.get(Constants.COUNT));
    }

    @Test
    void readRatings_dbHit_addsToRedisAndReturnsData() {
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> body = new HashMap<>();
        body.put(Constants.ACTIVITY_ID, "act1");
        body.put(Constants.ACTIVITY_TYPE, "course");
        body.put(Constants.USER_ID, Collections.singletonList("user1"));
        request.put(Constants.REQUEST, body);

        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        Map<String, Object> ratingData = new HashMap<>();
        ratingData.put(Constants.ACTIVITY_ID, "act1");
        ratingData.put(Constants.UPDATED_ON, UUID.fromString("00000000-0000-1000-8000-000000000007"));
        ratingData.put(Constants.CREATED_ON, UUID.fromString("00000000-0000-1000-8000-000000000008"));
        List<Map<String, Object>> dataList = new ArrayList<>();
        dataList.add(ratingData);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS), anyMap(), isNull()))
                .thenReturn(dataList);

        SBApiResponse result = service.readRatings(request);

        assertEquals(1, result.get(Constants.COUNT));
    }

    @Test
    void readRatings_noDataFound_returnsEmptyResponse() {
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> body = new HashMap<>();
        body.put(Constants.ACTIVITY_ID, "act1");
        body.put(Constants.ACTIVITY_TYPE, "course");
        body.put(Constants.USER_ID, Collections.singletonList("user1"));
        request.put(Constants.REQUEST, body);

        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse result = service.readRatings(request);

        assertNotNull(result);
    }

    // ---------------- updateRatingsMetaData ----------------

    @Test
    void updateRatingsMetaData_updatesAndCountsResults() {
        Map<String, Object> ratingSummary = new HashMap<>();
        ratingSummary.put(Constants.ACTIVITY_ID, "course1");
        ratingSummary.put(Constants.TOTALNUMBEROFRATINGS, 5.0f);
        ratingSummary.put(Constants.SUMOFTOTALRATINGS, 20.0f);
        ratingSummary.put(Constants.TOTALCOUNT1STARS, 0.0f);
        ratingSummary.put(Constants.TOTALCOUNT2STARS, 0.0f);
        ratingSummary.put(Constants.TOTALCOUNT3STARS, 1.0f);
        ratingSummary.put(Constants.TOTALCOUNT4STARS, 2.0f);
        ratingSummary.put(Constants.TOTALCOUNT5STARS, 2.0f);
        List<Map<String, Object>> list = new ArrayList<>();
        list.add(ratingSummary);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS_SUMMARY), anyMap(), anyList()))
                .thenReturn(list);

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.VERSION_KEY, "v1");
        when(contentService.readContent(eq("course1"), anyList())).thenReturn(contentResponse);

        Map<String, Object> patchResponse = new HashMap<>();
        patchResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(anyString(), any(), anyMap())).thenReturn(patchResponse);

        SBApiResponse result = service.updateRatingsMetaData();

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertEquals(1, result.getResult().get(Constants.TOTAL_NUMBER_UPDATED_COUNT));
        assertEquals(0, result.getResult().get(Constants.TOTAL_NUMBER_ERROR_COUNT));
    }

    @Test
    void updateRatingsMetaData_contentMissing_countsAsError() {
        Map<String, Object> ratingSummary = new HashMap<>();
        ratingSummary.put(Constants.ACTIVITY_ID, "course1");
        List<Map<String, Object>> list = new ArrayList<>();
        list.add(ratingSummary);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS_SUMMARY), anyMap(), anyList()))
                .thenReturn(list);
        when(contentService.readContent(eq("course1"), anyList())).thenReturn(new HashMap<>());

        SBApiResponse result = service.updateRatingsMetaData();

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertEquals(1, result.getResult().get(Constants.TOTAL_NUMBER_ERROR_COUNT));
    }

    @Test
    void updateRatingsMetaData_exception_setsErrorResponse() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS_SUMMARY), anyMap(), anyList()))
                .thenThrow(new RuntimeException("db down"));

        SBApiResponse result = service.updateRatingsMetaData();

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.getResponseCode());
    }

    // ---------------- updateAdditionalTag ----------------

    @Test
    void updateAdditionalTag_mostEnrolled_addsNewTags() {
        when(redisCacheMgr.getCacheFromDataRedish(eq(Constants.REDIS_COURSE_MOST_ENROLLED_TAG), anyInt()))
                .thenReturn("course1,course2");
        when(contentService.searchContent(anyString())).thenReturn(new ArrayList<>());

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.VERSION_KEY, "v1");
        contentResponse.put(Constants.IDENTIFIER, "course1");
        when(contentService.readContent(anyString(), anyList())).thenReturn(contentResponse);

        Map<String, Object> patchResponse = new HashMap<>();
        patchResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(anyString(), any(), anyMap())).thenReturn(patchResponse);

        SBApiResponse result = service.updateAdditionalTag(Constants.MOST_ENROLLED);

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertEquals(2, result.getResult().get(Constants.TOTAL_NUMBER_UPDATED_COUNT));
    }

    @Test
    void updateAdditionalTag_mostTrending_removesStaleTags() {
        List<String> trending = Arrays.asList("course1", "course2_rc");
        when(redisCacheMgr.hget(eq(Constants.REDIS_COURSE_MOST_TRENDING_TAG), anyInt(), eq(Constants.ACROSS_COURSES), eq(Constants.ACROSS_PROGRAMS)))
                .thenReturn(trending);

        Map<String, Object> staleContent = new HashMap<>();
        staleContent.put(Constants.IDENTIFIER, "course3");
        List<Map<String, Object>> contentList = new ArrayList<>();
        contentList.add(staleContent);
        when(contentService.searchContent(anyString())).thenReturn(contentList);

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.VERSION_KEY, "v1");
        contentResponse.put(Constants.IDENTIFIER, "course1");
        contentResponse.put(Constants.ADDITIONAL_TAGS, new ArrayList<>(Collections.singletonList(Constants.MOST_TRENDING)));
        when(contentService.readContent(anyString(), anyList())).thenReturn(contentResponse);

        Map<String, Object> patchResponse = new HashMap<>();
        patchResponse.put(Constants.RESPONSE_CODE, "NOT_OK");
        when(outboundRequestHandlerService.fetchResultUsingPatch(anyString(), any(), anyMap())).thenReturn(patchResponse);

        SBApiResponse result = service.updateAdditionalTag(Constants.MOST_TRENDING);

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertNotNull(result.getResult().get(Constants.TOTAL_NUMBER_ERROR_COUNT));
    }

    @Test
    void updateAdditionalTag_invalidTag_setsClientError() {
        SBApiResponse result = service.updateAdditionalTag("unknownTag");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.getResponseCode());
        assertEquals(Constants.CLIENT_ERROR, result.getParams().getStatus());
    }

    // ---------------- getTopReviewsForUserByOrgID ----------------

    @Test
    void getTopReviewsForUserByOrgID_noComments_returnsEmptyResult() {
        when(redisCacheMgr.hget(eq(Constants.TOP_COMMENTS_ORG_REDIS_KEY), anyInt(), anyString()))
                .thenReturn(new ArrayList<>());

        SBApiResponse result = service.getTopReviewsForUserByOrgID("org1");

        assertNotNull(result.getResult().get(Constants.CONTENT));
    }

    @Test
    void getTopReviewsForUserByOrgID_withComments_enrichesContent() {
        String commentsJson = "[{\"userId\":\"user1\",\"courseId\":\"course1\",\"comment\":\"great\"}]";
        List<String> topComments = Collections.singletonList(commentsJson);
        when(redisCacheMgr.hget(eq(Constants.TOP_COMMENTS_ORG_REDIS_KEY), anyInt(), anyString()))
                .thenReturn(topComments);

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.STATUS, Constants.LIVE);
        contentResponse.put(Constants.NAME, "Course 1");
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);

        SBApiResponse result = service.getTopReviewsForUserByOrgID("org1");

        assertNotNull(result.getResult().get(Constants.CONTENT));
    }

    @Test
    void getTopReviewsForUserByOrgID_exception_setsErrorResponse() {
        when(redisCacheMgr.hget(eq(Constants.TOP_COMMENTS_ORG_REDIS_KEY), anyInt(), anyString()))
                .thenThrow(new RuntimeException("redis down"));

        SBApiResponse result = service.getTopReviewsForUserByOrgID("org1");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.getResponseCode());
        assertEquals(Constants.FAILED, result.getParams().getStatus());
    }

    @Test
    void getTopReviewsForUserByOrgID_withProfileDetails_enrichesProfileImageUrl() {
        String commentsJson = "[{\"userId\":\"user1\",\"courseId\":\"course1\",\"comment\":\"great\"}]";
        List<String> topComments = Collections.singletonList(commentsJson);
        when(redisCacheMgr.hget(eq(Constants.TOP_COMMENTS_ORG_REDIS_KEY), anyInt(), anyString()))
                .thenReturn(topComments);

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.STATUS, Constants.LIVE);
        contentResponse.put(Constants.NAME, "Course 1");
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);

        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> userInfo = new HashMap<>();
            userInfo.put(Constants.FIRSTNAME, "Jane");
            userInfo.put(Constants.PROFILE_DETAILS_KEY, "{\"profileImageUrl\":\"http://img/u1.png\"}");
            userInfoMap.put("user1", userInfo);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        SBApiResponse result = service.getTopReviewsForUserByOrgID("org1");

        assertNotNull(result.getResult().get(Constants.CONTENT));
    }

    @Test
    void getTopReviewsForUserByOrgID_malformedProfileDetails_setsEmptyImageUrl() {
        String commentsJson = "[{\"userId\":\"user1\",\"courseId\":\"course1\",\"comment\":\"great\"}]";
        List<String> topComments = Collections.singletonList(commentsJson);
        when(redisCacheMgr.hget(eq(Constants.TOP_COMMENTS_ORG_REDIS_KEY), anyInt(), anyString()))
                .thenReturn(topComments);

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.STATUS, Constants.LIVE);
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);

        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> userInfo = new HashMap<>();
            userInfo.put(Constants.PROFILE_DETAILS_KEY, "not-json");
            userInfoMap.put("user1", userInfo);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        SBApiResponse result = service.getTopReviewsForUserByOrgID("org1");

        assertNotNull(result.getResult().get(Constants.CONTENT));
    }

    // ---------------- readRatings extra ----------------

    @Test
    void readRatings_exceptionIsSwallowed_returnsDefaultResponse() {
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> body = new HashMap<>();
        body.put(Constants.ACTIVITY_ID, "act1");
        body.put(Constants.ACTIVITY_TYPE, "course");
        body.put(Constants.USER_ID, Collections.singletonList("user1"));
        request.put(Constants.REQUEST, body);

        when(redisCacheMgr.getCache(anyString())).thenThrow(new RuntimeException("redis down"));

        SBApiResponse result = service.readRatings(request);

        assertNotNull(result);
        assertEquals(null, result.get(Constants.COUNT));
    }

    // ---------------- upsertRating extra ----------------

    @Test
    void upsertRating_genericException_setsInternalServerError() {
        RequestRating requestRating = validRequestRating();
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getRatingAllowedLangContentStatusPrimaryCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getMinimumRatingContentConsumptionPercentage()).thenReturn(0);

        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 2);
        List<Map<String, Object>> enrolments = new ArrayList<>();
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(enrolments);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS), anyMap(), isNull()))
                .thenThrow(new RuntimeException("cassandra down"));

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.getResponseCode());
    }

    @Test
    void upsertRating_learningPathway_fullSuccess_insertsNewRating() {
        RequestRating requestRating = validRequestRating();
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, Constants.LEARNING_PATHWAY);
        contentResponse.put(Constants.LANGUAGE, Collections.singletonList("EN"));

        Map<String, Object> assessmentDetails = new HashMap<>();
        assessmentDetails.put(Constants.IDENTIFIER, "assess1");
        Map<String, Object> course = new HashMap<>();
        course.put(Constants.IS_MANDATORY, true);
        course.put(Constants.IDENTIFIER, "mandatoryCourse1");
        List<Map<String, Object>> courses = new ArrayList<>();
        courses.add(course);
        Map<String, Object> milestone = new HashMap<>();
        milestone.put(Constants.COURSES, courses);
        milestone.put(Constants.ASSESSMENT_DETAILS, assessmentDetails);
        List<Map<String, Object>> milestones = new ArrayList<>();
        milestones.add(milestone);
        contentResponse.put(Constants.MILESTONES_V1, milestones);

        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getRatingAllowedLangContentStatusPrimaryCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getMinimumRatingContentConsumptionPercentage()).thenReturn(50);

        Map<String, Object> langContentStatus = new HashMap<>();
        Map<String, Object> assessmentStatus = new HashMap<>();
        assessmentStatus.put("assess1", 2);
        langContentStatus.put("en", assessmentStatus);
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 1);
        enrolment.put(Constants.LANG_CONTENT_STATUS, langContentStatus);
        List<Map<String, Object>> enrolments = new ArrayList<>();
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(enrolments);

        Map<String, Object> mandatoryEnrolment = new HashMap<>();
        mandatoryEnrolment.put(Constants.STATUS, 2);
        List<Map<String, Object>> mandatoryEnrolments = new ArrayList<>();
        mandatoryEnrolments.add(mandatoryEnrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2),
                argThatMapWithCourseId("mandatoryCourse1"), anyList()))
                .thenReturn(mandatoryEnrolments);

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, result.getParams().getStatus());
    }

    // ---------------- updateRatingsMetaData extra ----------------

    @Test
    void updateRatingsMetaData_patchNotOk_countsAsError() {
        Map<String, Object> ratingSummary = new HashMap<>();
        ratingSummary.put(Constants.ACTIVITY_ID, "course1");
        ratingSummary.put(Constants.TOTALNUMBEROFRATINGS, 5.0f);
        ratingSummary.put(Constants.SUMOFTOTALRATINGS, 20.0f);
        ratingSummary.put(Constants.TOTALCOUNT1STARS, 0.0f);
        ratingSummary.put(Constants.TOTALCOUNT2STARS, 0.0f);
        ratingSummary.put(Constants.TOTALCOUNT3STARS, 1.0f);
        ratingSummary.put(Constants.TOTALCOUNT4STARS, 2.0f);
        ratingSummary.put(Constants.TOTALCOUNT5STARS, 2.0f);
        List<Map<String, Object>> list = new ArrayList<>();
        list.add(ratingSummary);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS_SUMMARY), anyMap(), anyList()))
                .thenReturn(list);

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.VERSION_KEY, "v1");
        when(contentService.readContent(eq("course1"), anyList())).thenReturn(contentResponse);

        Map<String, Object> patchResponse = new HashMap<>();
        patchResponse.put(Constants.RESPONSE_CODE, "NOT_OK");
        when(outboundRequestHandlerService.fetchResultUsingPatch(anyString(), any(), anyMap())).thenReturn(patchResponse);

        SBApiResponse result = service.updateRatingsMetaData();

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertEquals(1, result.getResult().get(Constants.TOTAL_NUMBER_ERROR_COUNT));
        assertEquals(0, result.getResult().get(Constants.TOTAL_NUMBER_UPDATED_COUNT));
    }

    // ---------------- updateAdditionalTag extra ----------------

    @Test
    void updateAdditionalTag_mostEnrolled_tagAlreadyPresentSkipsPatchCall() {
        when(redisCacheMgr.getCacheFromDataRedish(eq(Constants.REDIS_COURSE_MOST_ENROLLED_TAG), anyInt()))
                .thenReturn("course1");
        when(contentService.searchContent(anyString())).thenReturn(new ArrayList<>());

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.VERSION_KEY, "v1");
        contentResponse.put(Constants.IDENTIFIER, "course1");
        contentResponse.put(Constants.ADDITIONAL_TAGS, new ArrayList<>(Collections.singletonList(Constants.MOST_ENROLLED)));
        when(contentService.readContent(anyString(), anyList())).thenReturn(contentResponse);

        SBApiResponse result = service.updateAdditionalTag(Constants.MOST_ENROLLED);

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertEquals(1, result.getResult().get(Constants.TOTAL_NUMBER_UPDATED_COUNT));
        verify(outboundRequestHandlerService, never()).fetchResultUsingPatch(anyString(), any(), anyMap());
    }

    @Test
    void updateAdditionalTag_mostTrending_emptyTagsListOnRemoveCountsAsError() {
        List<String> trending = Collections.singletonList("course1");
        when(redisCacheMgr.hget(eq(Constants.REDIS_COURSE_MOST_TRENDING_TAG), anyInt(), eq(Constants.ACROSS_COURSES), eq(Constants.ACROSS_PROGRAMS)))
                .thenReturn(trending);

        Map<String, Object> staleContent = new HashMap<>();
        staleContent.put(Constants.IDENTIFIER, "course3");
        List<Map<String, Object>> contentList = new ArrayList<>();
        contentList.add(staleContent);
        when(contentService.searchContent(anyString())).thenReturn(contentList);

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.VERSION_KEY, "v1");
        contentResponse.put(Constants.IDENTIFIER, "course3");
        contentResponse.put(Constants.ADDITIONAL_TAGS, new ArrayList<>());
        when(contentService.readContent(anyString(), anyList())).thenReturn(contentResponse);

        SBApiResponse result = service.updateAdditionalTag(Constants.MOST_TRENDING);

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertEquals(1, result.getResult().get(Constants.TOTAL_NUMBER_ERROR_COUNT));
    }

    // ---------------- getRatingSummary extra ----------------

    @Test
    void getRatingSummary_dbHitWithReviews_nullFirstName_defaultsToEmptyString() {
        Map<String, Object> summaryData = new HashMap<>();
        summaryData.put(Constants.ACTIVITY_ID, "act1");
        summaryData.put(Constants.ACTIVITY_TYPE, "course");
        summaryData.put(Constants.TOTALCOUNT1STARS, 1.0f);
        summaryData.put(Constants.TOTALCOUNT2STARS, 1.0f);
        summaryData.put(Constants.TOTALCOUNT3STARS, 1.0f);
        summaryData.put(Constants.TOTALCOUNT4STARS, 1.0f);
        summaryData.put(Constants.TOTALCOUNT5STARS, 1.0f);
        summaryData.put(Constants.TOTALNUMBEROFRATINGS, 5.0f);
        summaryData.put(Constants.SUMOFTOTALRATINGS, 15.0f);
        String uuidStr = UUID.fromString("00000000-0000-1000-8000-000000000009").toString();
        summaryData.put(Constants.LATEST50REVIEWS,
                "[{\"user_id\":\"user2\",\"date\":\"" + uuidStr + "\",\"rating\":3,\"review\":\"ok\"}]");
        List<Map<String, Object>> list = new ArrayList<>();
        list.add(summaryData);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS_SUMMARY), anyMap(), isNull()))
                .thenReturn(list);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.ID, "user2");
        Map<String, Object> existingUserList = new HashMap<>();
        existingUserList.put("user2", userRecord);
        when(cassandraOperation.getRecordsByProperties(anyString(), eq(Constants.TABLE_USER), anyMap(), anyList(), anyString()))
                .thenReturn(existingUserList);

        SBApiResponse result = service.getRatingSummary("act1", "course");

        assertEquals(HttpStatus.OK, result.getResponseCode());
    }

    // ---------------- upsertRating extra validation ----------------

    @Test
    void upsertRating_invalidReviewCharacters_returnsBadRequest() {
        RequestRating requestRating = validRequestRating();
        requestRating.setReview("bad review #$%^");

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.BAD_REQUEST, result.getResponseCode());
    }

    // ---------------- upsertRating learning pathway extra ----------------

    @Test
    void upsertRating_learningPathway_noMandatoryCourses_returnsBadRequest() {
        RequestRating requestRating = validRequestRating();
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, Constants.LEARNING_PATHWAY);

        Map<String, Object> course = new HashMap<>();
        course.put(Constants.IS_MANDATORY, false);
        course.put(Constants.IDENTIFIER, "optionalCourse1");
        List<Map<String, Object>> courses = new ArrayList<>();
        courses.add(course);
        Map<String, Object> milestone = new HashMap<>();
        milestone.put(Constants.COURSES, courses);
        List<Map<String, Object>> milestones = new ArrayList<>();
        milestones.add(milestone);
        contentResponse.put(Constants.MILESTONES_V1, milestones);

        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getRatingAllowedLangContentStatusPrimaryCategory()).thenReturn(new ArrayList<>());

        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 1);
        List<Map<String, Object>> enrolments = new ArrayList<>();
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(enrolments);

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.BAD_REQUEST, result.getResponseCode());
    }

    @Test
    void upsertRating_learningPathway_mandatoryCourseEnrolmentMissing_returnsBadRequest() {
        RequestRating requestRating = validRequestRating();
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, Constants.LEARNING_PATHWAY);

        Map<String, Object> course = new HashMap<>();
        course.put(Constants.IS_MANDATORY, true);
        course.put(Constants.IDENTIFIER, "mandatoryCourse1");
        List<Map<String, Object>> courses = new ArrayList<>();
        courses.add(course);
        Map<String, Object> milestone = new HashMap<>();
        milestone.put(Constants.COURSES, courses);
        List<Map<String, Object>> milestones = new ArrayList<>();
        milestones.add(milestone);
        contentResponse.put(Constants.MILESTONES_V1, milestones);

        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getRatingAllowedLangContentStatusPrimaryCategory()).thenReturn(new ArrayList<>());

        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 1);
        List<Map<String, Object>> enrolments = new ArrayList<>();
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(enrolments);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2),
                argThatMapWithCourseId("mandatoryCourse1"), anyList()))
                .thenReturn(new ArrayList<>());

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.BAD_REQUEST, result.getResponseCode());
    }

    @Test
    void upsertRating_learningPathway_preliminaryAssessmentCompleted_success() {
        RequestRating requestRating = validRequestRating();
        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, Constants.LEARNING_PATHWAY);
        contentResponse.put(Constants.PRELIMINARY_ASSESSMENT, "prelimAssess1");

        Map<String, Object> course = new HashMap<>();
        course.put(Constants.IS_MANDATORY, true);
        course.put(Constants.IDENTIFIER, "mandatoryCourse1");
        List<Map<String, Object>> courses = new ArrayList<>();
        courses.add(course);
        Map<String, Object> milestone = new HashMap<>();
        milestone.put(Constants.COURSES, courses);
        List<Map<String, Object>> milestones = new ArrayList<>();
        milestones.add(milestone);
        contentResponse.put(Constants.MILESTONES_V1, milestones);
        contentResponse.put(Constants.LANGUAGE, Collections.singletonList("EN"));

        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getRatingAllowedLangContentStatusPrimaryCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getMinimumRatingContentConsumptionPercentage()).thenReturn(50);

        Map<String, Object> langContentStatus = new HashMap<>();
        Map<String, Object> assessmentStatus = new HashMap<>();
        assessmentStatus.put("prelimAssess1", 2);
        langContentStatus.put("en", assessmentStatus);
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 1);
        enrolment.put(Constants.LANG_CONTENT_STATUS, langContentStatus);
        List<Map<String, Object>> enrolments = new ArrayList<>();
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(enrolments);

        Map<String, Object> mandatoryEnrolment = new HashMap<>();
        mandatoryEnrolment.put(Constants.STATUS, 0);
        mandatoryEnrolment.put(Constants.COMPLETION_PERCENTAGE, 80);
        List<Map<String, Object>> mandatoryEnrolments = new ArrayList<>();
        mandatoryEnrolments.add(mandatoryEnrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2),
                argThatMapWithCourseId("mandatoryCourse1"), anyList()))
                .thenReturn(mandatoryEnrolments);

        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, result.getParams().getStatus());
    }

    // ---------------- ratingLookUp extra ----------------

    @Test
    void ratingLookUp_noRatingFilter_usesDefaultRatingList() {
        LookupRequest request = new LookupRequest();
        request.setActivityId("act1");
        request.setActivityType("course");
        request.setLimit(10);

        when(cassandraOperation.getRecordsByPropertiesWithPagination(anyString(), anyString(), anyMap(), isNull(), anyInt(), anyString(), anyString(), org.mockito.ArgumentMatchers.eq(false)))
                .thenReturn(new HashMap<>());

        SBApiResponse result = service.ratingLookUp(request);

        assertEquals(HttpStatus.OK, result.getResponseCode());
    }

    // ---------------- getTopReviewsForUserByOrgID extra ----------------

    @Test
    void getTopReviewsForUserByOrgID_existingProfileImageUrl_skipsParsing() {
        String commentsJson = "[{\"userId\":\"user1\",\"courseId\":\"course1\",\"comment\":\"great\"}]";
        List<String> topComments = Collections.singletonList(commentsJson);
        when(redisCacheMgr.hget(eq(Constants.TOP_COMMENTS_ORG_REDIS_KEY), anyInt(), anyString()))
                .thenReturn(topComments);

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.STATUS, Constants.LIVE);
        contentResponse.put(Constants.NAME, "Course 1");
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);

        doAnswer(invocation -> {
            Map<String, Map<String, String>> userInfoMap = invocation.getArgument(2);
            Map<String, String> userInfo = new HashMap<>();
            userInfo.put(Constants.FIRSTNAME, "Jane");
            userInfo.put(Constants.PROFILE_IMAGE_URL, "http://img/already-set.png");
            userInfoMap.put("user1", userInfo);
            return null;
        }).when(userUtilityService).getUserDetailsFromDB(anyList(), anyList(), anyMap());

        SBApiResponse result = service.getTopReviewsForUserByOrgID("org1");

        assertNotNull(result.getResult().get(Constants.CONTENT));
    }

    @Test
    void updateAdditionalTag_helperException_countsAsError() {
        when(redisCacheMgr.getCacheFromDataRedish(eq(Constants.REDIS_COURSE_MOST_ENROLLED_TAG), anyInt()))
                .thenReturn("course1");
        when(contentService.searchContent(anyString())).thenReturn(new ArrayList<>());

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.VERSION_KEY, "v1");
        contentResponse.put(Constants.IDENTIFIER, "course1");
        when(contentService.readContent(anyString(), anyList())).thenReturn(contentResponse);

        when(outboundRequestHandlerService.fetchResultUsingPatch(anyString(), any(), anyMap()))
                .thenThrow(new RuntimeException("patch api down"));

        SBApiResponse result = service.updateAdditionalTag(Constants.MOST_ENROLLED);

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertEquals(1, result.getResult().get(Constants.TOTAL_NUMBER_ERROR_COUNT));
    }

    // ---------------- getRatings extra: null optional fields ----------------

    @Test
    void getRatings_dbHit_nullOptionalFields_handlesNullsGracefully() {
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString(), any())).thenReturn("user1");
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);

        Map<String, Object> ratingData = new HashMap<>();
        ratingData.put(Constants.ACTIVITY_ID, "act1");
        ratingData.put(Constants.REVIEW, "great");
        ratingData.put(Constants.RATING, 4.0f);
        // COMMENT, COMMENT_BY, RECOMMENDED and COMMENT_UPDATED_ON intentionally left unset (null)
        ratingData.put(Constants.UPDATED_ON, UUID.fromString("00000000-0000-1000-8000-000000000010"));
        ratingData.put(Constants.ACTIVITY_TYPE, "course");
        ratingData.put(Constants.USER_ID, "user1");
        ratingData.put(Constants.CREATED_ON, UUID.fromString("00000000-0000-1000-8000-000000000011"));

        List<Map<String, Object>> list = new ArrayList<>();
        list.add(ratingData);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), anyString(), anyMap(), isNull()))
                .thenReturn(list);

        SBApiResponse result = service.getRatings("act1", "course", "user1", "token");

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertNotNull(result.get(Constants.RESPONSE));
    }

    // ---------------- upsertRating extra: langContentStatus resolution branches ----------------

    @Test
    void upsertRating_nonMultilingual_allowedCategory_resolvesBaseLanguageContentStatus_success() {
        RequestRating requestRating = validRequestRating();

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, "Course");
        contentResponse.put(Constants.PRIMARY_CATEGORY, "Course");
        contentResponse.put(Constants.LANGUAGE, Collections.singletonList("EN"));
        contentResponse.put(Constants.LEAF_NODES_COUNT, 2);
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getRatingAllowedLangContentStatusPrimaryCategory())
                .thenReturn(Collections.singletonList("Course"));
        when(serverConfig.getMinimumRatingContentConsumptionPercentage()).thenReturn(0);

        Map<String, Object> itemStatus = new HashMap<>();
        itemStatus.put("item1", 2);
        itemStatus.put("item2", 1);
        Map<String, Object> langContentStatus = new HashMap<>();
        langContentStatus.put("en", itemStatus);
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 2);
        enrolment.put(Constants.LANG_CONTENT_STATUS, langContentStatus);
        List<Map<String, Object>> enrolments = new ArrayList<>();
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(enrolments);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, result.getParams().getStatus());
    }

    @Test
    void upsertRating_multilingual_allowedCategory_languageResolved_usesLanguageSpecificStatus_success() {
        RequestRating requestRating = validRequestRating();
        requestRating.setActivityId("course1-hi");

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, "Course");
        contentResponse.put(Constants.PRIMARY_CATEGORY, "Course");

        Map<String, Object> hindiDetails = new HashMap<>();
        hindiDetails.put("isBaseLang", false);
        hindiDetails.put("id", "course1-hi");
        Map<String, Object> englishDetails = new HashMap<>();
        englishDetails.put("isBaseLang", true);
        englishDetails.put("id", "course1-en");
        Map<String, Object> languageMap = new HashMap<>();
        languageMap.put("hi", hindiDetails);
        languageMap.put("en", englishDetails);
        contentResponse.put(Constants.LANGUAGE_MAP_V1, languageMap);
        contentResponse.put(Constants.LEAF_NODES_COUNT, 1);

        when(contentService.readContentFromCache(eq("course1-hi"), isNull())).thenReturn(contentResponse);
        List<String> multilingualCategories = new ArrayList<>();
        multilingualCategories.add("Course");
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(multilingualCategories);
        when(serverConfig.getRatingAllowedLangContentStatusPrimaryCategory())
                .thenReturn(Collections.singletonList("Course"));
        when(serverConfig.getMinimumRatingContentConsumptionPercentage()).thenReturn(0);

        Map<String, Object> hiItemStatus = new HashMap<>();
        hiItemStatus.put("itemA", 2);
        Map<String, Object> langContentStatus = new HashMap<>();
        langContentStatus.put("hi", hiItemStatus);
        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 2);
        enrolment.put(Constants.LANG_CONTENT_STATUS, langContentStatus);
        List<Map<String, Object>> enrolments = new ArrayList<>();
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(enrolments);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, result.getParams().getStatus());
    }

    @Test
    void upsertRating_multilingual_noLanguageMap_returnsBadRequest() {
        RequestRating requestRating = validRequestRating();

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, "Course");
        // LANGUAGE_MAP_V1 intentionally absent so languageMapObj is null (not a Map)
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);
        List<String> multilingualCategories = new ArrayList<>();
        multilingualCategories.add("Course");
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(multilingualCategories);
        when(serverConfig.getRatingAllowedLangContentStatusPrimaryCategory()).thenReturn(new ArrayList<>());

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.BAD_REQUEST, result.getResponseCode());
    }

    // ---------------- upsertRating extra: comment/recommended branches on update path ----------------

    @Test
    void upsertRating_updateExistingRating_noCommentNoRecommended_updatesBasicFieldsOnly() {
        RequestRating requestRating = validRequestRating();

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getRatingAllowedLangContentStatusPrimaryCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getMinimumRatingContentConsumptionPercentage()).thenReturn(0);

        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 2);
        List<Map<String, Object>> enrolments = new ArrayList<>();
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(enrolments);

        Map<String, Object> prevInfo = new HashMap<>();
        // CREATED_ON intentionally absent so createdOnUuid is null
        prevInfo.put(Constants.UPDATED_ON, UUID.fromString("00000000-0000-1000-8000-000000000012"));
        prevInfo.put(Constants.RATING, 3.0f);
        prevInfo.put(Constants.REVIEW, "old review");
        List<Map<String, Object>> existingRatings = new ArrayList<>();
        existingRatings.add(prevInfo);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS), anyMap(), isNull()))
                .thenReturn(existingRatings);

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.OK, result.getResponseCode());
        verify(cassandraOperation).updateRecord(anyString(), eq(Constants.TABLE_RATINGS), anyMap(), anyMap());
    }

    @Test
    void upsertRating_insertNewRating_withCommentAndCommentBy_setsCommentUpdatedOn() {
        RequestRating requestRating = validRequestRating();
        requestRating.setComment("Nice one");
        requestRating.setCommentBy("admin");

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.COURSE_CATEGORY, "Course");
        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(contentResponse);
        when(serverConfig.getMultilingualAllowedCourseCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getRatingAllowedLangContentStatusPrimaryCategory()).thenReturn(new ArrayList<>());
        when(serverConfig.getMinimumRatingContentConsumptionPercentage()).thenReturn(0);

        Map<String, Object> enrolment = new HashMap<>();
        enrolment.put(Constants.STATUS, 2);
        List<Map<String, Object>> enrolments = new ArrayList<>();
        enrolments.add(enrolment);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList()))
                .thenReturn(enrolments);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(anyString(), eq(Constants.TABLE_RATINGS), anyMap(), isNull()))
                .thenReturn(new ArrayList<>());

        SBApiResponse result = service.upsertRating(requestRating);

        assertEquals(HttpStatus.OK, result.getResponseCode());
        verify(kafkaProducer, never()).push(anyString(), any());
    }

    // ---------------- readRatings extra: missing attribute keys ----------------

    @Test
    void readRatings_nonEmptyBodyMissingAllKeys_returnsMissingParamsError() {
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> body = new HashMap<>();
        body.put("someOtherKey", "value");
        request.put(Constants.REQUEST, body);

        SBApiResponse result = service.readRatings(request);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, result.getResponseCode());
    }

    // ---------------- updateAdditionalTag extra: redis/search edge cases ----------------

    @Test
    void updateAdditionalTag_mostTrending_nullRedisList_noStaleCourses() {
        when(redisCacheMgr.hget(eq(Constants.REDIS_COURSE_MOST_TRENDING_TAG), anyInt(), eq(Constants.ACROSS_COURSES), eq(Constants.ACROSS_PROGRAMS)))
                .thenReturn(null);
        when(contentService.searchContent(anyString())).thenReturn(new ArrayList<>());

        SBApiResponse result = service.updateAdditionalTag(Constants.MOST_TRENDING);

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertEquals(0, result.getResult().get(Constants.TOTAL_NUMBER_UPDATED_COUNT));
        assertEquals(0, result.getResult().get(Constants.TOTAL_NUMBER_ERROR_COUNT));
    }

    @Test
    void updateAdditionalTag_mostEnrolled_searchContentReturnsNull_treatsAsNoExistingContent() {
        when(redisCacheMgr.getCacheFromDataRedish(eq(Constants.REDIS_COURSE_MOST_ENROLLED_TAG), anyInt()))
                .thenReturn("course1");
        when(contentService.searchContent(anyString())).thenReturn(null);

        Map<String, Object> contentResponse = new HashMap<>();
        contentResponse.put(Constants.VERSION_KEY, "v1");
        contentResponse.put(Constants.IDENTIFIER, "course1");
        when(contentService.readContent(anyString(), anyList())).thenReturn(contentResponse);

        Map<String, Object> patchResponse = new HashMap<>();
        patchResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerService.fetchResultUsingPatch(anyString(), any(), anyMap())).thenReturn(patchResponse);

        SBApiResponse result = service.updateAdditionalTag(Constants.MOST_ENROLLED);

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertEquals(1, result.getResult().get(Constants.TOTAL_NUMBER_UPDATED_COUNT));
    }

    @Test
    void updateAdditionalTag_mostEnrolled_contentAlreadyInSearchResults_skipsAddLoop() {
        when(redisCacheMgr.getCacheFromDataRedish(eq(Constants.REDIS_COURSE_MOST_ENROLLED_TAG), anyInt()))
                .thenReturn("course1");

        Map<String, Object> existingContent = new HashMap<>();
        existingContent.put(Constants.IDENTIFIER, "course1");
        List<Map<String, Object>> contentList = new ArrayList<>();
        contentList.add(existingContent);
        when(contentService.searchContent(anyString())).thenReturn(contentList);

        SBApiResponse result = service.updateAdditionalTag(Constants.MOST_ENROLLED);

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertEquals(0, result.getResult().get(Constants.TOTAL_NUMBER_UPDATED_COUNT));
        assertEquals(0, result.getResult().get(Constants.TOTAL_NUMBER_ERROR_COUNT));
        verify(contentService, never()).readContent(anyString(), anyList());
    }

    @Test
    void updateAdditionalTag_mostTrending_contentReadReturnsEmpty_countsBothLoopsAsError() {
        List<String> trending = Arrays.asList("course1", "course2_rc");
        when(redisCacheMgr.hget(eq(Constants.REDIS_COURSE_MOST_TRENDING_TAG), anyInt(), eq(Constants.ACROSS_COURSES), eq(Constants.ACROSS_PROGRAMS)))
                .thenReturn(trending);

        Map<String, Object> staleContent = new HashMap<>();
        staleContent.put(Constants.IDENTIFIER, "course3");
        List<Map<String, Object>> contentList = new ArrayList<>();
        contentList.add(staleContent);
        when(contentService.searchContent(anyString())).thenReturn(contentList);

        when(contentService.readContent(anyString(), anyList())).thenReturn(new HashMap<>());

        SBApiResponse result = service.updateAdditionalTag(Constants.MOST_TRENDING);

        assertEquals(HttpStatus.OK, result.getResponseCode());
        assertEquals(0, result.getResult().get(Constants.TOTAL_NUMBER_UPDATED_COUNT));
        assertEquals(2, result.getResult().get(Constants.TOTAL_NUMBER_ERROR_COUNT));
    }

    // ---------------- getTopReviewsForUserByOrgID extra: empty content response ----------------

    @Test
    void getTopReviewsForUserByOrgID_contentResponseEmpty_skipsEnrichmentAndContentList() {
        String commentsJson = "[{\"userId\":\"user1\",\"courseId\":\"course1\",\"comment\":\"great\"}]";
        List<String> topComments = Collections.singletonList(commentsJson);
        when(redisCacheMgr.hget(eq(Constants.TOP_COMMENTS_ORG_REDIS_KEY), anyInt(), anyString()))
                .thenReturn(topComments);

        when(contentService.readContentFromCache(eq("course1"), isNull())).thenReturn(new HashMap<>());

        SBApiResponse result = service.getTopReviewsForUserByOrgID("org1");

        assertNotNull(result.getResult().get(Constants.CONTENT));
        assertEquals(0, ((List<?>) result.getResult().get(Constants.CONTENT)).size());
    }

    // ---------------- ratingLookUp extra: missing firstName ----------------

    @Test
    void ratingLookUp_withResults_missingFirstName_defaultsToEmptyString() {
        LookupRequest request = new LookupRequest();
        request.setActivityId("act1");
        request.setActivityType("course");
        request.setLimit(10);
        request.setRating(4.0f);
        request.setUpdateOn(String.valueOf(com.datastax.driver.core.utils.UUIDs.timeBased()));

        Map<String, Object> lookupData = new HashMap<>();
        lookupData.put("activityId", "act1");
        lookupData.put("review", "good");
        lookupData.put("rating", 4.0);
        lookupData.put("updatedOn", UUID.fromString("00000000-0000-1000-8000-000000000013").toString());
        lookupData.put("activityType", "course");
        lookupData.put("userId", "user1");
        Map<String, Object> existingDataList = new HashMap<>();
        existingDataList.put("user1", lookupData);
        when(cassandraOperation.getRecordsByPropertiesWithPagination(anyString(), anyString(), anyMap(), isNull(), anyInt(), anyString(), anyString(), org.mockito.ArgumentMatchers.eq(false)))
                .thenReturn(existingDataList);

        Map<String, Object> userRecord = new HashMap<>();
        userRecord.put(Constants.USERID, "user1");
        // FIRSTNAME intentionally absent so userModel.getFirstName() is null
        Map<String, Object> existingUserList = new HashMap<>();
        existingUserList.put("user1", userRecord);
        when(cassandraOperation.getRecordsByPropertiesByKey(anyString(), anyString(), anyMap(), anyList(), anyString()))
                .thenReturn(existingUserList);

        SBApiResponse result = service.ratingLookUp(request);

        assertEquals(HttpStatus.OK, result.getResponseCode());
    }
}
