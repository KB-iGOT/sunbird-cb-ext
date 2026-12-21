package org.sunbird.portal.badgedashboard.dto;

import org.junit.jupiter.api.Test;
import org.sunbird.portal.badgedashboard.dto.BadgeDashboardDto.BadgePerformanceRate;
import org.sunbird.portal.badgedashboard.dto.BadgeDashboardDto.CourseCompletionRate;
import org.sunbird.portal.badgedashboard.dto.BadgeDashboardDto.RecentBadgeActivity;
import org.sunbird.portal.badgedashboard.dto.BadgeDashboardDto.TrendData;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class BadgeDashboardDtoTest {

    @Test
    void badgeDashboardDto_gettersAndSetters_roundTrip() {
        BadgeDashboardDto dto = new BadgeDashboardDto();

        TrendData totalBadgeCount = new TrendData(10.0, 0.1, Collections.singletonList("up"));
        TrendData liveCourseWithBadgeCount = new TrendData(5.0, 0.2, Collections.singletonList("down"));
        TrendData totalBadgeAwardedCount = new TrendData(20.0, 0.3, Collections.singletonList("up"));
        TrendData activeLearners = new TrendData(100.0, 0.4, Collections.singletonList("flat"));
        TrendData badgeEarningRate = new TrendData(0.5, 0.5, Collections.singletonList("up"));

        dto.setTotalBadgeCount(totalBadgeCount);
        dto.setLiveCourseWithBadgeCount(liveCourseWithBadgeCount);
        dto.setTotalBadgeAwardedCount(totalBadgeAwardedCount);
        dto.setActiveLearners(activeLearners);
        dto.setBadgeEarningRate(badgeEarningRate);

        List<BadgePerformanceRate> performanceRates = Arrays.asList(new BadgePerformanceRate("Badge1", 1, 50));
        List<CourseCompletionRate> completionRates = Arrays.asList(new CourseCompletionRate("Course1", 100, 60));
        List<RecentBadgeActivity> recentActivities = Arrays.asList(
                new RecentBadgeActivity("user1", "User One", "badge1", "Badge Title"));

        dto.setBadgePerformanceRate(performanceRates);
        dto.setContentCompletionRate(completionRates);
        dto.setRecentBadgeActivity(recentActivities);

        assertEquals(totalBadgeCount, dto.getTotalBadgeCount());
        assertEquals(liveCourseWithBadgeCount, dto.getLiveCourseWithBadgeCount());
        assertEquals(totalBadgeAwardedCount, dto.getTotalBadgeAwardedCount());
        assertEquals(activeLearners, dto.getActiveLearners());
        assertEquals(badgeEarningRate, dto.getBadgeEarningRate());
        assertEquals(performanceRates, dto.getBadgePerformanceRate());
        assertEquals(completionRates, dto.getContentCompletionRate());
        assertEquals(recentActivities, dto.getRecentBadgeActivity());
    }

    @Test
    void trendData_noArgConstructor_allowsSettersAndGetters() {
        TrendData trendData = new TrendData();
        trendData.setTotalCount(42.0);
        trendData.setCountRate(0.42);
        trendData.setTrend(Collections.singletonList("up"));

        assertEquals(42.0, trendData.getTotalCount());
        assertEquals(0.42, trendData.getCountRate());
        assertEquals(Collections.singletonList("up"), trendData.getTrend());
    }

    @Test
    void trendData_allArgsConstructor_setsFields() {
        TrendData trendData = new TrendData(1.0, 2.0, Arrays.asList("a", "b"));

        assertEquals(1.0, trendData.getTotalCount());
        assertEquals(2.0, trendData.getCountRate());
        assertEquals(Arrays.asList("a", "b"), trendData.getTrend());
    }

    @Test
    void badgePerformanceRate_noArgConstructor_allowsSettersAndGetters() {
        BadgePerformanceRate rate = new BadgePerformanceRate();
        rate.setBadgeName("Badge X");
        rate.setRank(3);
        rate.setUserCount(25);

        assertEquals("Badge X", rate.getBadgeName());
        assertEquals(3, rate.getRank());
        assertEquals(25, rate.getUserCount());
    }

    @Test
    void badgePerformanceRate_allArgsConstructor_setsFields() {
        BadgePerformanceRate rate = new BadgePerformanceRate("Badge Y", 2, 75);

        assertEquals("Badge Y", rate.getBadgeName());
        assertEquals(2, rate.getRank());
        assertEquals(75, rate.getUserCount());
    }

    @Test
    void courseCompletionRate_noArgConstructor_allowsSettersAndGetters() {
        CourseCompletionRate rate = new CourseCompletionRate();
        rate.setCourseName("Course X");
        rate.setTotalEnrolments(200);
        rate.setTotalCompletionsWithBadge(80);

        assertEquals("Course X", rate.getCourseName());
        assertEquals(200, rate.getTotalEnrolments());
        assertEquals(80, rate.getTotalCompletionsWithBadge());
    }

    @Test
    void courseCompletionRate_allArgsConstructor_setsFields() {
        CourseCompletionRate rate = new CourseCompletionRate("Course Y", 300, 150);

        assertEquals("Course Y", rate.getCourseName());
        assertEquals(300, rate.getTotalEnrolments());
        assertEquals(150, rate.getTotalCompletionsWithBadge());
    }

    @Test
    void recentBadgeActivity_noArgConstructor_allowsSettersAndGetters() {
        RecentBadgeActivity activity = new RecentBadgeActivity();
        activity.setUserId("u1");
        activity.setUserName("User One");
        activity.setBadgeId("b1");
        activity.setBadgeTitle("Badge One");

        assertEquals("u1", activity.getUserId());
        assertEquals("User One", activity.getUserName());
        assertEquals("b1", activity.getBadgeId());
        assertEquals("Badge One", activity.getBadgeTitle());
    }

    @Test
    void recentBadgeActivity_allArgsConstructor_setsFields() {
        RecentBadgeActivity activity = new RecentBadgeActivity("u2", "User Two", "b2", "Badge Two");

        assertEquals("u2", activity.getUserId());
        assertEquals("User Two", activity.getUserName());
        assertEquals("b2", activity.getBadgeId());
        assertEquals("Badge Two", activity.getBadgeTitle());
    }

    @Test
    void badgeDashboardDto_defaultFieldsAreNull() {
        BadgeDashboardDto dto = new BadgeDashboardDto();

        assertNull(dto.getTotalBadgeCount());
        assertNull(dto.getLiveCourseWithBadgeCount());
        assertNull(dto.getTotalBadgeAwardedCount());
        assertNull(dto.getActiveLearners());
        assertNull(dto.getBadgeEarningRate());
        assertNull(dto.getBadgePerformanceRate());
        assertNull(dto.getContentCompletionRate());
        assertNull(dto.getRecentBadgeActivity());
    }
}
