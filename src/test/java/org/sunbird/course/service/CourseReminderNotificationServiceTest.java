package org.sunbird.course.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.NotificationUtil;
import org.sunbird.core.config.PropertiesConfig;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CourseReminderNotificationServiceTest {

	@Mock
	private CassandraOperation cassandraOperation;
	@Mock
	private CbExtServerProperties serverProperties;
	@Mock
	private NotificationUtil notificationUtil;
	@Mock
	private PropertiesConfig configuration;

	private CourseReminderNotificationService service;

	@BeforeEach
	void setUp() {
		MockitoAnnotations.openMocks(this);
		service = new CourseReminderNotificationService(cassandraOperation, serverProperties, notificationUtil, configuration);
	}

	@Test
	void testInitiateCourseReminderEmail_whenFeatureDisabled() {
		when(serverProperties.isIncompleteCoursesAlertEnabled()).thenReturn(false);
		service.initiateCourseReminderEmail();
		// nothing should blow up, and cassandra should never be queried
		verify(cassandraOperation, never()).searchByWhereClause(anyString(), anyString(), anyList(), any());
	}

	@Test
	void testInitiateCourseReminderEmail_happyPath() {
		when(serverProperties.isIncompleteCoursesAlertEnabled()).thenReturn(true);
		when(serverProperties.getIncompleteCoursesLastAccessTime()).thenReturn(1000L);
		when(serverProperties.getCourseLinkUrl()).thenReturn("http://course/");
		when(serverProperties.getSenderEmailAddress()).thenReturn("sender@test.com");
		when(serverProperties.getNotificationServiceHost()).thenReturn("http://notify");
		when(serverProperties.getNotificationEventEndpoint()).thenReturn("/event");
		when(configuration.getHierarchyStoreKeyspaceName()).thenReturn("hierarchy_store");

		Map<String, Object> userCourse = new HashMap<>();
		userCourse.put(Constants.COURSE_ID, "course-1");
		userCourse.put(Constants.BATCH_ID, "batch-1");
		userCourse.put(Constants.USER_ID, "user-1");
		userCourse.put(Constants.COMPLETION_PERCENTAGE, 45.0f);
		userCourse.put(Constants.LAST_ACCESS_TIME, new java.util.Date());
		List<Map<String, Object>> userCoursesList = Collections.singletonList(userCourse);

		when(cassandraOperation.searchByWhereClause(eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME),
				eq(Constants.USER_CONTENT_CONSUMPTION_v2), anyList(), any())).thenReturn(userCoursesList);

		Map<String, Object> courseHierarchyRecord = new HashMap<>();
		courseHierarchyRecord.put(Constants.IDENTIFIER, "course-1");
		courseHierarchyRecord.put(Constants.HIERARCHY, "{\"name\":\"Course One\",\"posterImage\":\"poster.png\"}");
		when(cassandraOperation.getRecordsByProperties(eq("hierarchy_store"), eq(Constants.CONTENT_HIERARCHY),
				anyMap(), anyList())).thenReturn(Collections.singletonList(courseHierarchyRecord));

		when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
				eq(Constants.EXCLUDE_USER_EMAILS), eq(null), anyList())).thenReturn(new ArrayList<>());

		Map<String, Object> userDetail = new HashMap<>();
		userDetail.put(Constants.ID, "user-1");
		userDetail.put(Constants.PROFILE_DETAILS_KEY,
				"{\"personalDetails\":{\"primaryEmail\":\"user1@test.com\"}}");
		when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
				anyMap(), anyList())).thenReturn(Collections.singletonList(userDetail));

		service.initiateCourseReminderEmail();

		// allow the async notification task to execute before verifying, instead of a fixed sleep
		verify(notificationUtil, timeout(2000)).sendNotification(anyList(), anyMap(), anyString(), anyString(),
				eq(Constants.INCOMPLETE_COURSES), eq(Constants.INCOMPLETE_COURSES_MAIL_SUBJECT));
	}

	@Test
	void testInitiateCourseReminderEmail_withEmptyUserCoursesList() {
		when(serverProperties.isIncompleteCoursesAlertEnabled()).thenReturn(true);
		when(serverProperties.getIncompleteCoursesLastAccessTime()).thenReturn(1000L);
		when(cassandraOperation.searchByWhereClause(anyString(), anyString(), anyList(), any()))
				.thenReturn(new ArrayList<>());

		assertDoesNotThrow(() -> service.initiateCourseReminderEmail());
	}

	@Test
	void testInitiateCourseReminderEmail_whenCassandraThrowsException() {
		when(serverProperties.isIncompleteCoursesAlertEnabled()).thenReturn(true);
		when(serverProperties.getIncompleteCoursesLastAccessTime()).thenReturn(1000L);
		when(cassandraOperation.searchByWhereClause(anyString(), anyString(), anyList(), any()))
				.thenThrow(new RuntimeException("cassandra failure"));

		// should be caught internally and not propagate
		assertDoesNotThrow(() -> service.initiateCourseReminderEmail());
	}

	@Test
	void testInitiateCourseReminderEmail_missingThumbnail_skipsAddingIncompleteCourse() {
		when(serverProperties.isIncompleteCoursesAlertEnabled()).thenReturn(true);
		when(serverProperties.getIncompleteCoursesLastAccessTime()).thenReturn(1000L);
		when(configuration.getHierarchyStoreKeyspaceName()).thenReturn("hierarchy_store");

		Map<String, Object> userCourse = new HashMap<>();
		userCourse.put(Constants.COURSE_ID, "course-1");
		userCourse.put(Constants.BATCH_ID, "batch-1");
		userCourse.put(Constants.USER_ID, "user-1");
		userCourse.put(Constants.COMPLETION_PERCENTAGE, 45.0f);
		userCourse.put(Constants.LAST_ACCESS_TIME, new java.util.Date());
		List<Map<String, Object>> userCoursesList = Collections.singletonList(userCourse);

		when(cassandraOperation.searchByWhereClause(eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME),
				eq(Constants.USER_CONTENT_CONSUMPTION_v2), anyList(), any())).thenReturn(userCoursesList);

		// hierarchy has a name but no posterImage, so thumbnail stays null
		Map<String, Object> courseHierarchyRecord = new HashMap<>();
		courseHierarchyRecord.put(Constants.IDENTIFIER, "course-1");
		courseHierarchyRecord.put(Constants.HIERARCHY, "{\"name\":\"Course One\"}");
		when(cassandraOperation.getRecordsByProperties(eq("hierarchy_store"), eq(Constants.CONTENT_HIERARCHY),
				anyMap(), anyList())).thenReturn(Collections.singletonList(courseHierarchyRecord));

		when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
				eq(Constants.EXCLUDE_USER_EMAILS), eq(null), anyList())).thenReturn(new ArrayList<>());
		when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
				anyMap(), anyList())).thenReturn(new ArrayList<>());

		assertDoesNotThrow(() -> service.initiateCourseReminderEmail());

		verify(notificationUtil, never()).sendNotification(anyList(), anyMap(), anyString(), anyString(),
				anyString(), anyString());
	}

	@Test
	void testInitiateCourseReminderEmail_excludedEmail_doesNotSendNotification() {
		when(serverProperties.isIncompleteCoursesAlertEnabled()).thenReturn(true);
		when(serverProperties.getIncompleteCoursesLastAccessTime()).thenReturn(1000L);
		when(configuration.getHierarchyStoreKeyspaceName()).thenReturn("hierarchy_store");

		Map<String, Object> userCourse = new HashMap<>();
		userCourse.put(Constants.COURSE_ID, "course-1");
		userCourse.put(Constants.BATCH_ID, "batch-1");
		userCourse.put(Constants.USER_ID, "user-1");
		userCourse.put(Constants.COMPLETION_PERCENTAGE, 45.0f);
		userCourse.put(Constants.LAST_ACCESS_TIME, new java.util.Date());
		List<Map<String, Object>> userCoursesList = Collections.singletonList(userCourse);

		when(cassandraOperation.searchByWhereClause(eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME),
				eq(Constants.USER_CONTENT_CONSUMPTION_v2), anyList(), any())).thenReturn(userCoursesList);

		Map<String, Object> courseHierarchyRecord = new HashMap<>();
		courseHierarchyRecord.put(Constants.IDENTIFIER, "course-1");
		courseHierarchyRecord.put(Constants.HIERARCHY, "{\"name\":\"Course One\",\"posterImage\":\"poster.png\"}");
		when(cassandraOperation.getRecordsByProperties(eq("hierarchy_store"), eq(Constants.CONTENT_HIERARCHY),
				anyMap(), anyList())).thenReturn(Collections.singletonList(courseHierarchyRecord));

		Map<String, Object> excludedEmailRecord = new HashMap<>();
		excludedEmailRecord.put(Constants.EMAIL, "user1@test.com");
		when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
				eq(Constants.EXCLUDE_USER_EMAILS), eq(null), anyList()))
				.thenReturn(Collections.singletonList(excludedEmailRecord));

		Map<String, Object> userDetail = new HashMap<>();
		userDetail.put(Constants.ID, "user-1");
		userDetail.put(Constants.PROFILE_DETAILS_KEY,
				"{\"personalDetails\":{\"primaryEmail\":\"user1@test.com\"}}");
		when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
				anyMap(), anyList())).thenReturn(Collections.singletonList(userDetail));

		assertDoesNotThrow(() -> service.initiateCourseReminderEmail());

		verify(notificationUtil, never()).sendNotification(anyList(), anyMap(), anyString(), anyString(),
				anyString(), anyString());
	}

	@Test
	void testInitiateCourseReminderEmail_badCompletionPercentageType_isCaughtAndSkipped() {
		when(serverProperties.isIncompleteCoursesAlertEnabled()).thenReturn(true);
		when(serverProperties.getIncompleteCoursesLastAccessTime()).thenReturn(1000L);
		when(configuration.getHierarchyStoreKeyspaceName()).thenReturn("hierarchy_store");

		Map<String, Object> userCourse = new HashMap<>();
		userCourse.put(Constants.COURSE_ID, "course-1");
		userCourse.put(Constants.BATCH_ID, "batch-1");
		userCourse.put(Constants.USER_ID, "user-1");
		userCourse.put(Constants.COMPLETION_PERCENTAGE, "not-a-float");
		userCourse.put(Constants.LAST_ACCESS_TIME, new java.util.Date());
		List<Map<String, Object>> userCoursesList = Collections.singletonList(userCourse);

		when(cassandraOperation.searchByWhereClause(eq(Constants.SUNBIRD_COURSES_KEY_SPACE_NAME),
				eq(Constants.USER_CONTENT_CONSUMPTION_v2), anyList(), any())).thenReturn(userCoursesList);

		Map<String, Object> courseHierarchyRecord = new HashMap<>();
		courseHierarchyRecord.put(Constants.IDENTIFIER, "course-1");
		courseHierarchyRecord.put(Constants.HIERARCHY, "{\"name\":\"Course One\",\"posterImage\":\"poster.png\"}");
		when(cassandraOperation.getRecordsByProperties(eq("hierarchy_store"), eq(Constants.CONTENT_HIERARCHY),
				anyMap(), anyList())).thenReturn(Collections.singletonList(courseHierarchyRecord));

		when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
				eq(Constants.EXCLUDE_USER_EMAILS), eq(null), anyList())).thenReturn(new ArrayList<>());
		when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME), eq(Constants.TABLE_USER),
				anyMap(), anyList())).thenReturn(new ArrayList<>());

		assertDoesNotThrow(() -> service.initiateCourseReminderEmail());

		verify(notificationUtil, never()).sendNotification(anyList(), anyMap(), anyString(), anyString(),
				anyString(), anyString());
	}
}
