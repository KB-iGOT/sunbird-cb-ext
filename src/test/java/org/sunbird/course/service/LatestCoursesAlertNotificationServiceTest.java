package org.sunbird.course.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.springframework.web.client.RestTemplate;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.NotificationUtil;
import org.sunbird.course.model.Content;
import org.sunbird.course.model.NewCourseData;
import org.sunbird.course.model.Result;

import java.util.ArrayList;
import java.util.Arrays;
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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class LatestCoursesAlertNotificationServiceTest {

	@Mock
	private CbExtServerProperties serverProperties;
	@Mock
	private NotificationUtil notificationUtil;
	@Mock
	private CassandraOperation cassandraOperation;

	private LatestCoursesAlertNotificationService service;

	@BeforeEach
	void setUp() {
		MockitoAnnotations.openMocks(this);
		service = new LatestCoursesAlertNotificationService(serverProperties, notificationUtil, cassandraOperation);
	}

	private Content buildContent(String identifier, String name, String poster, String duration) {
		Content content = new Content();
		content.setIdentifier(identifier);
		content.setName(name);
		content.setPosterImage(poster);
		content.setDuration(duration);
		content.setDescription("desc");
		return content;
	}

	private NewCourseData buildNewCourseData(List<Content> contents) {
		NewCourseData data = new NewCourseData();
		Result result = new Result();
		result.setCount(contents.size());
		result.setContent(contents);
		data.setResult(result);
		return data;
	}

	@Test
	void testInitiateLatestCourseAlertEmail_whenDisabled() {
		when(serverProperties.isLatestCoursesAlertEnabled()).thenReturn(false);
		service.initiateLatestCourseAlertEmail();
		verify(cassandraOperation, never()).getRecordsByProperties(anyString(), anyString(), anyMap(), any());
	}

	@Test
	void testInitiateLatestCourseAlertEmail_belowMinLimit() {
		LatestCoursesAlertNotificationService spyService = Mockito.spy(service);
		when(serverProperties.isLatestCoursesAlertEnabled()).thenReturn(true);
		when(serverProperties.getLatestCoursesAlertContentMinLimit()).thenReturn(5);
		NewCourseData data = buildNewCourseData(Collections.singletonList(buildContent("c1", "Name", "poster", "100")));
		doReturn(data).when(spyService).getLatestAddedCourses();

		spyService.initiateLatestCourseAlertEmail();

		verify(spyService, Mockito.never()).sendNewCourseEmail(any());
	}

	@Test
	void testInitiateLatestCourseAlertEmail_happyPath() {
		LatestCoursesAlertNotificationService spyService = Mockito.spy(service);
		when(serverProperties.isLatestCoursesAlertEnabled()).thenReturn(true);
		when(serverProperties.getLatestCoursesAlertContentMinLimit()).thenReturn(1);
		NewCourseData data = buildNewCourseData(Collections.singletonList(buildContent("c1", "Name", "poster", "100")));
		doReturn(data).when(spyService).getLatestAddedCourses();
		doReturn(true).when(spyService).sendNewCourseEmail(data);

		spyService.initiateLatestCourseAlertEmail();

		verify(cassandraOperation).deleteRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.EMAIL_RECORD_TABLE),
				anyMap());
		verify(cassandraOperation).insertRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.EMAIL_RECORD_TABLE),
				anyMap());
	}

	@Test
	void testInitiateLatestCourseAlertEmail_whenSendEmailFails() {
		LatestCoursesAlertNotificationService spyService = Mockito.spy(service);
		when(serverProperties.isLatestCoursesAlertEnabled()).thenReturn(true);
		when(serverProperties.getLatestCoursesAlertContentMinLimit()).thenReturn(1);
		NewCourseData data = buildNewCourseData(Collections.singletonList(buildContent("c1", "Name", "poster", "100")));
		doReturn(data).when(spyService).getLatestAddedCourses();
		doReturn(false).when(spyService).sendNewCourseEmail(data);

		spyService.initiateLatestCourseAlertEmail();

		verify(cassandraOperation, Mockito.never()).insertRecord(anyString(), anyString(), anyMap());
	}

	@Test
	void testInitiateLatestCourseAlertEmail_whenGetLatestCoursesThrows() {
		LatestCoursesAlertNotificationService spyService = Mockito.spy(service);
		when(serverProperties.isLatestCoursesAlertEnabled()).thenReturn(true);
		Mockito.doThrow(new RuntimeException("boom")).when(spyService).getLatestAddedCourses();

		spyService.initiateLatestCourseAlertEmail();

		verify(spyService, never()).sendNewCourseEmail(any());
	}

	@Test
	void testSendNewCourseEmail_happyPath_sendToAllUserFalse() {
		when(serverProperties.getCourseLinkUrl()).thenReturn("http://course/");
		when(serverProperties.isLatestCoursesAlertSendToAllUser()).thenReturn(false);
		when(serverProperties.getLatestCoursesAlertUserEmailList()).thenReturn(Arrays.asList("a@test.com"));
		when(serverProperties.getSenderEmailAddress()).thenReturn("sender@test.com");
		when(serverProperties.getNotificationServiceHost()).thenReturn("http://notify");
		when(serverProperties.getNotificationEventEndpoint()).thenReturn("/event");
		when(serverProperties.getLatestCoursesAlertEmailSubject()).thenReturn("New Courses");

		NewCourseData data = buildNewCourseData(
				Arrays.asList(buildContent("c1", "new course name", "poster", "3600"),
						buildContent(null, null, null, null)));

		boolean result = service.sendNewCourseEmail(data);

		assertTrue(result);
		verify(notificationUtil, timeout(2000)).sendNotification(eq(Arrays.asList("a@test.com")), anyMap(),
				anyString(), anyString(), eq(Constants.NEW_COURSES), eq("New Courses"));
	}

	@Test
	void testSendNewCourseEmail_whenExceptionThrown_returnsFalse() {
		boolean result = service.sendNewCourseEmail(new NewCourseData());
		assertFalse(result);
	}

	@Test
	void testSendNewCourseEmail_sendToAllUser_true() {
		when(serverProperties.getCourseLinkUrl()).thenReturn("http://course/");
		when(serverProperties.isLatestCoursesAlertSendToAllUser()).thenReturn(true);
		when(serverProperties.getLatestCoursesAlertUserEmailList()).thenReturn(new ArrayList<>());
		when(serverProperties.getLatestCoursesAlertSearchUserFields()).thenReturn(Arrays.asList("profiledetails"));
		when(serverProperties.getSbUrl()).thenReturn("http://sb");
		when(serverProperties.getUserSearchEndPoint()).thenReturn("/search");
		when(serverProperties.getSbApiKey()).thenReturn("apikey");
		when(serverProperties.getSenderEmailAddress()).thenReturn("sender@test.com");
		when(serverProperties.getNotificationServiceHost()).thenReturn("http://notify");
		when(serverProperties.getNotificationEventEndpoint()).thenReturn("/event");
		when(serverProperties.getLatestCoursesAlertEmailSubject()).thenReturn("New Courses");
		when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
				eq(Constants.EXCLUDE_USER_EMAILS), eq(null), any())).thenReturn(new ArrayList<>());

		NewCourseData data = buildNewCourseData(
				Collections.singletonList(buildContent("c1", "new course name", "poster", "3600")));

		try (MockedConstruction<RestTemplate> mocked = Mockito.mockConstruction(RestTemplate.class,
				(mock, context) -> when(mock.postForObject(anyString(), any(), eq(Map.class)))
						.thenThrow(new RuntimeException("network down")))) {
			boolean result = service.sendNewCourseEmail(data);
			assertFalse(result);
		}
	}

	@Test
	void testGetLatestAddedCourses_returnsParsedData() {
		when(serverProperties.getLatestCoursesAlertSchedulerTimeGap()).thenReturn(48L);
		when(serverProperties.getLatestCoursesAlertContentLimit()).thenReturn(20);
		when(serverProperties.getLatestCoursesAlertSearchContentFields()).thenReturn(Arrays.asList("identifier"));
		when(serverProperties.getKmBaseHost()).thenReturn("http://km");
		when(serverProperties.getKmBaseContentSearch()).thenReturn("/contentsearch");
		when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
				eq(Constants.EMAIL_RECORD_TABLE), anyMap(), any())).thenReturn(new ArrayList<>());

		Map<String, Object> contentMap = new HashMap<>();
		contentMap.put("identifier", "c1");
		contentMap.put("name", "course one");
		contentMap.put("posterImage", "poster.png");
		contentMap.put("duration", "3600");

		Map<String, Object> resultMap = new HashMap<>();
		resultMap.put("count", 1);
		resultMap.put("content", Collections.singletonList(contentMap));

		Map<String, Object> responseMap = new HashMap<>();
		responseMap.put("responseCode", "OK");
		responseMap.put("result", resultMap);

		try (MockedConstruction<RestTemplate> mocked = Mockito.mockConstruction(RestTemplate.class,
				(mock, context) -> when(mock.postForObject(anyString(), any(), eq(Map.class)))
						.thenReturn(responseMap))) {
			NewCourseData newCourseData = service.getLatestAddedCourses();
			assertNotNull(newCourseData);
			assertNotNull(newCourseData.getResult());
			assertEquals(1, newCourseData.getResult().getContent().size());
			assertEquals("c1", newCourseData.getResult().getContent().get(0).getIdentifier());
		}
	}

	@Test
	void testGetLatestAddedCourses_whenMinEqualsMax_returnsNull() {
		String today = java.time.LocalDate.now().toString();
		Map<String, Object> emailRecord = new HashMap<>();
		emailRecord.put(Constants.LAST_SENT_DATE, today);
		when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
				eq(Constants.EMAIL_RECORD_TABLE), anyMap(), any())).thenReturn(Collections.singletonList(emailRecord));

		NewCourseData newCourseData = service.getLatestAddedCourses();
		assertNull(newCourseData);
	}

	@Test
	void testGetLatestAddedCourses_whenExceptionThrown_returnsNull() {
		when(cassandraOperation.getRecordsByProperties(eq(Constants.SUNBIRD_KEY_SPACE_NAME),
				eq(Constants.EMAIL_RECORD_TABLE), anyMap(), any())).thenThrow(new RuntimeException("db error"));

		NewCourseData newCourseData = service.getLatestAddedCourses();
		assertNull(newCourseData);
	}

	@Test
	void testFetchEmailIdsFromUserES_happyPath() {
		when(serverProperties.getLatestCoursesAlertSearchUserFields()).thenReturn(Arrays.asList("profiledetails"));
		when(serverProperties.getSbUrl()).thenReturn("http://sb");
		when(serverProperties.getUserSearchEndPoint()).thenReturn("/search");
		when(serverProperties.getSbApiKey()).thenReturn("apikey");
		when(serverProperties.getSenderEmailAddress()).thenReturn("sender@test.com");
		when(serverProperties.getNotificationServiceHost()).thenReturn("http://notify");
		when(serverProperties.getNotificationEventEndpoint()).thenReturn("/event");
		when(serverProperties.getLatestCoursesAlertEmailSubject()).thenReturn("New Courses");
		when(serverProperties.getLatestCoursesAlertUserEmailList()).thenReturn(new ArrayList<>());

		Map<String, Object> personalDetails = new HashMap<>();
		personalDetails.put("primaryEmail", "user1@test.com");
		Map<String, Object> profileDetails = new HashMap<>();
		profileDetails.put("personalDetails", personalDetails);
		Map<String, Object> contentItem = new HashMap<>();
		contentItem.put("profiledetails", profileDetails);

		Map<String, Object> responseObj = new HashMap<>();
		responseObj.put("content", Collections.singletonList(contentItem));
		responseObj.put("count", 1);

		Map<String, Object> resultMap = new HashMap<>();
		resultMap.put("response", responseObj);

		Map<String, Object> responseMap = new HashMap<>();
		responseMap.put("responseCode", "OK");
		responseMap.put("result", resultMap);

		try (MockedConstruction<RestTemplate> mocked = Mockito.mockConstruction(RestTemplate.class,
				(mock, context) -> when(mock.postForObject(anyString(), any(), eq(Map.class)))
						.thenReturn(responseMap))) {
			Boolean result = service.fetchEmailIdsFromUserES(new ArrayList<>(), new HashMap<>());
			assertTrue(result);
			verify(notificationUtil, timeout(2000)).sendNotification(any(), anyMap(), anyString(), anyString(),
					eq(Constants.NEW_COURSES), eq("New Courses"));
		}
	}

	@Test
	void testFetchResultUsingPost_parsesHttpClientErrorExceptionBody() {
		String errorBody = "{\"errCode\":\"BAD_REQUEST\",\"errMsg\":\"invalid request\"}";
		org.springframework.web.client.HttpClientErrorException clientError =
				new org.springframework.web.client.HttpClientErrorException(
						org.springframework.http.HttpStatus.BAD_REQUEST, "Bad Request",
						errorBody.getBytes(java.nio.charset.StandardCharsets.UTF_8),
						java.nio.charset.StandardCharsets.UTF_8);

		try (MockedConstruction<RestTemplate> mocked = Mockito.mockConstruction(RestTemplate.class,
				(mock, context) -> when(mock.postForObject(anyString(), any(), eq(Map.class)))
						.thenThrow(clientError))) {
			Map<String, Object> result = LatestCoursesAlertNotificationService.fetchResultUsingPost(
					"http://test-url", new HashMap<>(), new HashMap<>());

			assertNotNull(result);
			assertEquals("BAD_REQUEST", result.get("errCode"));
			assertEquals("invalid request", result.get("errMsg"));
		}
	}

	@Test
	void testFetchEmailIdsFromUserES_whenResponseCodeNotOk_sendsEmptyNotification() {
		when(serverProperties.getLatestCoursesAlertSearchUserFields()).thenReturn(Arrays.asList("profiledetails"));
		when(serverProperties.getSbUrl()).thenReturn("http://sb");
		when(serverProperties.getUserSearchEndPoint()).thenReturn("/search");
		when(serverProperties.getSbApiKey()).thenReturn("apikey");
		when(serverProperties.getSenderEmailAddress()).thenReturn("sender@test.com");
		when(serverProperties.getNotificationServiceHost()).thenReturn("http://notify");
		when(serverProperties.getNotificationEventEndpoint()).thenReturn("/event");
		when(serverProperties.getLatestCoursesAlertEmailSubject()).thenReturn("New Courses");

		Map<String, Object> responseMap = new HashMap<>();
		responseMap.put("responseCode", "CLIENT_ERROR");

		try (MockedConstruction<RestTemplate> mocked = Mockito.mockConstruction(RestTemplate.class,
				(mock, context) -> when(mock.postForObject(anyString(), any(), eq(Map.class)))
						.thenReturn(responseMap))) {
			Boolean result = service.fetchEmailIdsFromUserES(new ArrayList<>(), new HashMap<>());
			assertTrue(result);
			verify(notificationUtil, timeout(2000)).sendNotification(eq(new ArrayList<>()), anyMap(), anyString(),
					anyString(), eq(Constants.NEW_COURSES), eq("New Courses"));
		}
	}

	@Test
	void testFetchEmailIdsFromUserES_whenRestCallThrows_returnsFalse() {
		when(serverProperties.getLatestCoursesAlertSearchUserFields()).thenReturn(Arrays.asList("profiledetails"));
		when(serverProperties.getSbUrl()).thenReturn("http://sb");
		when(serverProperties.getUserSearchEndPoint()).thenReturn("/search");
		when(serverProperties.getSbApiKey()).thenReturn("apikey");

		try (MockedConstruction<RestTemplate> mocked = Mockito.mockConstruction(RestTemplate.class,
				(mock, context) -> when(mock.postForObject(anyString(), any(), eq(Map.class)))
						.thenThrow(new RuntimeException("connection refused")))) {
			Boolean result = service.fetchEmailIdsFromUserES(new ArrayList<>(), new HashMap<>());
			assertFalse(result);
		}
	}
}
