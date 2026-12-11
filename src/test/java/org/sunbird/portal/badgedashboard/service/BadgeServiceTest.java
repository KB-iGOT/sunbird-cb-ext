package org.sunbird.portal.badgedashboard.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.portal.badgedashboard.dto.BadgeDashboardDto;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

class BadgeServiceTest {

    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private CbExtServerProperties serverProperties;

    private BadgeService service;
    private final ObjectMapper mapper = new ObjectMapper();

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new BadgeService(redisCacheMgr, serverProperties);
        when(serverProperties.getRedisBadgeDashboardIndex()).thenReturn(1);
    }

    private String trendJson(double totalCount, double countRate, List<String> trend) throws Exception {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(Constants.FIELD_TOTAL_COUNT, totalCount);
        data.put(Constants.FIELD_COUNT_RATE, countRate);
        data.put(Constants.FIELD_TREND, trend);
        return mapper.writeValueAsString(data);
    }

    private Map<String, String> hashWith(String field, String jsonValue) {
        Map<String, String> map = new HashMap<>();
        map.put(field, jsonValue);
        return map;
    }

    // ---------- getDashboardBadgeDetails : happy path ----------

    @Test
    void getDashboardBadgeDetails_success() throws Exception {
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_ALL_COURSE_BADGE_COUNT_DIFF), anyInt()))
                .thenReturn(hashWith(Constants.FIELD_TOTAL_BADGES, trendJson(10, 5.0, Arrays.asList("up"))));
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_LIVE_COURSE_BADGE_COUNT_DIFF), anyInt()))
                .thenReturn(hashWith(Constants.FIELD_TOTAL_LIVE_BADGES, trendJson(8, 2.0, Arrays.asList("down"))));
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_TOTAL_BADGE_AWARDED_COUNT_DIFF), anyInt()))
                .thenReturn(hashWith(Constants.FIELD_BADGES_AWARDED, trendJson(100, 10.0, Arrays.asList("up"))));
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_ACTIVE_LEARNERS_COUNT_DIFF), anyInt()))
                .thenReturn(hashWith(Constants.FIELD_ACTIVE_LEARNERS_DIFF, trendJson(50, 1.0, Arrays.asList("up"))));
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_BADGE_EARNING_RATE_DIFF), anyInt()))
                .thenReturn(hashWith(Constants.FIELD_BADGE_EARNED_LEARNERS, trendJson(30, 3.0, Arrays.asList("down"))));

        Map<String, String> performanceHash = new HashMap<>();
        Map<String, Object> rate1 = new LinkedHashMap<>();
        rate1.put(Constants.FIELD_RANK, 2);
        rate1.put(Constants.FIELD_USER_COUNT, 20);
        Map<String, Object> rate2 = new LinkedHashMap<>();
        rate2.put(Constants.FIELD_RANK, 1);
        rate2.put(Constants.FIELD_USER_COUNT, 40);
        performanceHash.put("BadgeB", mapper.writeValueAsString(rate1));
        performanceHash.put("BadgeA", mapper.writeValueAsString(rate2));
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_BADGE_PERFORMANCE_RATE), anyInt()))
                .thenReturn(performanceHash);

        Map<String, String> completionHash = new HashMap<>();
        Map<String, Object> comp1 = new LinkedHashMap<>();
        comp1.put(Constants.FIELD_TOTAL_ENROLMENTS, 10);
        comp1.put(Constants.FIELD_TOTAL_COMPLETIONS_WITH_BADGE, 5);
        Map<String, Object> comp2 = new LinkedHashMap<>();
        comp2.put(Constants.FIELD_TOTAL_ENROLMENTS, 50);
        comp2.put(Constants.FIELD_TOTAL_COMPLETIONS_WITH_BADGE, 30);
        completionHash.put("CourseA", mapper.writeValueAsString(comp1));
        completionHash.put("CourseB", mapper.writeValueAsString(comp2));
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_CONTENT_COMPLETION_RATE), anyInt()))
                .thenReturn(completionHash);

        Map<String, Object> activity = new LinkedHashMap<>();
        activity.put(Constants.USER_ID, "u1");
        activity.put(Constants.USER_NAME, "User One");
        activity.put(Constants.BADGE_ID, "b1");
        activity.put(Constants.BADGE_TITLE, "Badge One");
        when(redisCacheMgr.getListFromDataRedis(eq(Constants.DASHBOARD_RECENT_BADGE_ACTIVITY), anyInt(), anyLong(), anyLong()))
                .thenReturn(Arrays.asList(mapper.writeValueAsString(activity)));

        SBApiResponse response = service.getDashboardBadgeDetails();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        BadgeDashboardDto dto = (BadgeDashboardDto) response.get(Constants.BADGE_DETAILS);
        assertEquals(10.0, dto.getTotalBadgeCount().getTotalCount());
        assertEquals(8.0, dto.getLiveCourseWithBadgeCount().getTotalCount());
        assertEquals(100.0, dto.getTotalBadgeAwardedCount().getTotalCount());
        assertEquals(50.0, dto.getActiveLearners().getTotalCount());
        assertEquals(30.0, dto.getBadgeEarningRate().getTotalCount());

        assertEquals(2, dto.getBadgePerformanceRate().size());
        assertEquals("BadgeA", dto.getBadgePerformanceRate().get(0).getBadgeName());
        assertEquals(1, dto.getBadgePerformanceRate().get(0).getRank());

        assertEquals(2, dto.getContentCompletionRate().size());
        assertEquals("CourseB", dto.getContentCompletionRate().get(0).getCourseName());

        assertEquals(1, dto.getRecentBadgeActivity().size());
        assertEquals("u1", dto.getRecentBadgeActivity().get(0).getUserId());
        assertEquals("User One", dto.getRecentBadgeActivity().get(0).getUserName());
        assertEquals("b1", dto.getRecentBadgeActivity().get(0).getBadgeId());
        assertEquals("Badge One", dto.getRecentBadgeActivity().get(0).getBadgeTitle());
    }

    // ---------- getTrendDataFromHash edge cases (via getDashboardBadgeDetails) ----------

    @Test
    void getDashboardBadgeDetails_hashDataNullReturnsNullTrendData() {
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_ALL_COURSE_BADGE_COUNT_DIFF), anyInt()))
                .thenReturn(null);
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_LIVE_COURSE_BADGE_COUNT_DIFF), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_TOTAL_BADGE_AWARDED_COUNT_DIFF), anyInt()))
                .thenReturn(hashWith(Constants.FIELD_BADGES_AWARDED, ""));
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_ACTIVE_LEARNERS_COUNT_DIFF), anyInt()))
                .thenReturn(hashWith("someOtherField", "{}"));
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_BADGE_EARNING_RATE_DIFF), anyInt()))
                .thenReturn(null);
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_BADGE_PERFORMANCE_RATE), anyInt()))
                .thenReturn(null);
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_CONTENT_COMPLETION_RATE), anyInt()))
                .thenReturn(null);
        when(redisCacheMgr.getListFromDataRedis(eq(Constants.DASHBOARD_RECENT_BADGE_ACTIVITY), anyInt(), anyLong(), anyLong()))
                .thenReturn(null);

        SBApiResponse response = service.getDashboardBadgeDetails();

        assertEquals(HttpStatus.OK, response.getResponseCode());
        BadgeDashboardDto dto = (BadgeDashboardDto) response.get(Constants.BADGE_DETAILS);
        assertNull(dto.getTotalBadgeCount());
        assertNull(dto.getLiveCourseWithBadgeCount());
        assertNull(dto.getTotalBadgeAwardedCount());
        assertNull(dto.getActiveLearners());
        assertNull(dto.getBadgeEarningRate());
        assertTrue(dto.getBadgePerformanceRate().isEmpty());
        assertTrue(dto.getContentCompletionRate().isEmpty());
        assertTrue(dto.getRecentBadgeActivity().isEmpty());
    }

    @Test
    void getDashboardBadgeDetails_trendNotAListIsIgnored() throws Exception {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put(Constants.FIELD_TOTAL_COUNT, 5.0);
        data.put(Constants.FIELD_COUNT_RATE, 1.0);
        data.put(Constants.FIELD_TREND, "not-a-list");
        String json = mapper.writeValueAsString(data);

        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_ALL_COURSE_BADGE_COUNT_DIFF), anyInt()))
                .thenReturn(hashWith(Constants.FIELD_TOTAL_BADGES, json));
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_LIVE_COURSE_BADGE_COUNT_DIFF), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_TOTAL_BADGE_AWARDED_COUNT_DIFF), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_ACTIVE_LEARNERS_COUNT_DIFF), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_BADGE_EARNING_RATE_DIFF), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_BADGE_PERFORMANCE_RATE), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_CONTENT_COMPLETION_RATE), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getListFromDataRedis(eq(Constants.DASHBOARD_RECENT_BADGE_ACTIVITY), anyInt(), anyLong(), anyLong()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.getDashboardBadgeDetails();

        BadgeDashboardDto dto = (BadgeDashboardDto) response.get(Constants.BADGE_DETAILS);
        assertEquals(5.0, dto.getTotalBadgeCount().getTotalCount());
        assertNull(dto.getTotalBadgeCount().getTrend());
    }

    // ---------- badge performance rate: null-rank sorting ----------

    @Test
    void getDashboardBadgeDetails_badgePerformanceRateNullRankSortedLast() throws Exception {
        mockAllEmptyExcept();

        Map<String, String> performanceHash = new LinkedHashMap<>();
        Map<String, Object> noRank = new LinkedHashMap<>();
        noRank.put(Constants.FIELD_USER_COUNT, 5);
        Map<String, Object> withRank = new LinkedHashMap<>();
        withRank.put(Constants.FIELD_RANK, 1);
        withRank.put(Constants.FIELD_USER_COUNT, 10);
        performanceHash.put("NoRankBadge", mapper.writeValueAsString(noRank));
        performanceHash.put("RankedBadge", mapper.writeValueAsString(withRank));
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_BADGE_PERFORMANCE_RATE), anyInt()))
                .thenReturn(performanceHash);

        SBApiResponse response = service.getDashboardBadgeDetails();

        BadgeDashboardDto dto = (BadgeDashboardDto) response.get(Constants.BADGE_DETAILS);
        assertEquals("RankedBadge", dto.getBadgePerformanceRate().get(0).getBadgeName());
        assertEquals("NoRankBadge", dto.getBadgePerformanceRate().get(1).getBadgeName());
    }

    @Test
    void getDashboardBadgeDetails_contentCompletionNullEnrolmentsSortedLast() throws Exception {
        mockAllEmptyExcept();

        Map<String, String> completionHash = new LinkedHashMap<>();
        Map<String, Object> noEnrolments = new LinkedHashMap<>();
        noEnrolments.put(Constants.FIELD_TOTAL_COMPLETIONS_WITH_BADGE, 1);
        Map<String, Object> withEnrolments = new LinkedHashMap<>();
        withEnrolments.put(Constants.FIELD_TOTAL_ENROLMENTS, 20);
        withEnrolments.put(Constants.FIELD_TOTAL_COMPLETIONS_WITH_BADGE, 15);
        completionHash.put("NoEnrolCourse", mapper.writeValueAsString(noEnrolments));
        completionHash.put("EnroledCourse", mapper.writeValueAsString(withEnrolments));
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_CONTENT_COMPLETION_RATE), anyInt()))
                .thenReturn(completionHash);

        SBApiResponse response = service.getDashboardBadgeDetails();

        BadgeDashboardDto dto = (BadgeDashboardDto) response.get(Constants.BADGE_DETAILS);
        assertEquals("EnroledCourse", dto.getContentCompletionRate().get(0).getCourseName());
        assertEquals("NoEnrolCourse", dto.getContentCompletionRate().get(1).getCourseName());
    }

    @Test
    void getDashboardBadgeDetails_recentActivityEmptyFieldsIgnored() {
        mockAllEmptyExcept();

        when(redisCacheMgr.getListFromDataRedis(eq(Constants.DASHBOARD_RECENT_BADGE_ACTIVITY), anyInt(), anyLong(), anyLong()))
                .thenReturn(Arrays.asList("", null, "{}"));

        SBApiResponse response = service.getDashboardBadgeDetails();

        BadgeDashboardDto dto = (BadgeDashboardDto) response.get(Constants.BADGE_DETAILS);
        // "" and null are skipped; "{}" produces an activity entry with all-null fields.
        assertEquals(1, dto.getRecentBadgeActivity().size());
        assertNull(dto.getRecentBadgeActivity().get(0).getUserId());
    }

    // Note: getDashboardBadgeDetails' own outer try/catch (which would set
    // INTERNAL_SERVER_ERROR + BADGE_DETAILS_FETCH_ERROR) is unreachable through mocking alone:
    // every redisCacheMgr/serverProperties call it makes is routed through a private helper
    // (getTrendDataFromHash / getBadgePerformanceRates / getContentCompletionRates /
    // getRecentBadgeActivityFromList) that already swallows exceptions internally. Exercising
    // that branch would require changing production code, which is out of scope here.

    @Test
    void getDashboardBadgeDetails_malformedJsonInTrendDataIsHandledGracefully() {
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_ALL_COURSE_BADGE_COUNT_DIFF), anyInt()))
                .thenReturn(hashWith(Constants.FIELD_TOTAL_BADGES, "not-valid-json"));
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_LIVE_COURSE_BADGE_COUNT_DIFF), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_TOTAL_BADGE_AWARDED_COUNT_DIFF), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_ACTIVE_LEARNERS_COUNT_DIFF), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_BADGE_EARNING_RATE_DIFF), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_BADGE_PERFORMANCE_RATE), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_CONTENT_COMPLETION_RATE), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getListFromDataRedis(eq(Constants.DASHBOARD_RECENT_BADGE_ACTIVITY), anyInt(), anyLong(), anyLong()))
                .thenReturn(new ArrayList<>());

        SBApiResponse response = service.getDashboardBadgeDetails();

        // Malformed json for one trend field is swallowed internally (own try/catch), overall call still OK.
        assertEquals(HttpStatus.OK, response.getResponseCode());
        BadgeDashboardDto dto = (BadgeDashboardDto) response.get(Constants.BADGE_DETAILS);
        assertNull(dto.getTotalBadgeCount());
    }

    private void mockAllEmptyExcept() {
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_ALL_COURSE_BADGE_COUNT_DIFF), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_LIVE_COURSE_BADGE_COUNT_DIFF), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_TOTAL_BADGE_AWARDED_COUNT_DIFF), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_ACTIVE_LEARNERS_COUNT_DIFF), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_BADGE_EARNING_RATE_DIFF), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_BADGE_PERFORMANCE_RATE), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getAllHashFieldsFromDataRedis(eq(Constants.DASHBOARD_CONTENT_COMPLETION_RATE), anyInt()))
                .thenReturn(new HashMap<>());
        when(redisCacheMgr.getListFromDataRedis(eq(Constants.DASHBOARD_RECENT_BADGE_ACTIVITY), anyInt(), anyLong(), anyLong()))
                .thenReturn(new ArrayList<>());
    }
}
