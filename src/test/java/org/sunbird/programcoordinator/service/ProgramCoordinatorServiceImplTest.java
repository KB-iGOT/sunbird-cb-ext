package org.sunbird.programcoordinator.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyShort;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.Pageable;
import org.springframework.http.HttpStatus;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.model.SearchUserApiContent;
import org.sunbird.common.model.SunbirdUserProfileDetail;
import org.sunbird.common.service.ContentService;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.Constants;
import org.sunbird.core.producer.Producer;
import org.sunbird.programcoordinator.dto.ProgramCoordinatorUpsertRequest;
import org.sunbird.programcoordinator.entity.ProgramCoordinatorEntity;
import org.sunbird.programcoordinator.entity.ProgramCoordinatorRoleEntity;
import org.sunbird.programcoordinator.repository.ProgramCoordinatorListDto;
import org.sunbird.programcoordinator.repository.ProgramCoordinatorRepository;
import org.sunbird.programcoordinator.repository.ProgramCoordinatorRoleRepository;
import org.sunbird.user.service.UserUtilityService;
import org.sunbird.user.util.notificationUtill.NotificationTriggerService;

class ProgramCoordinatorServiceImplTest {

    @Mock private ProgramCoordinatorRepository programCoordinatorRepository;
    @Mock private ProgramCoordinatorRoleRepository programCoordinatorRoleRepository;
    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private Producer kafkaProducer;
    @Mock private UserUtilityService userUtilityService;
    @Mock private ContentService contentService;
    @Mock private NotificationTriggerService notificationTriggerService;

    private ObjectMapper objectMapper;
    private ProgramCoordinatorServiceImpl service;

    private static final Short COORDINATOR_ROLE_ID = 1;
    private static final Short OTHER_ROLE_ID = 2;
    private static final Short BASE_ROLE_ID = COORDINATOR_ROLE_ID;
    private static final Short LEAD_TRAINER_ROLE_ID = 10;
    private static final String TOKEN = "valid-token";
    private static final String PROGRAM_ID = "program-1";
    private static final String ALLOWED_ROLE = "PROGRAM_MANAGER";

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        objectMapper = new ObjectMapper();

        service = new ProgramCoordinatorServiceImpl(programCoordinatorRepository, programCoordinatorRoleRepository,
                accessTokenValidator, redisCacheMgr, kafkaProducer, objectMapper, userUtilityService,
                contentService, notificationTriggerService);

        setField("sortableFields", Arrays.asList("createdOn", "updatedOn", "roleId"));
        setField("allowedRoles", Arrays.asList("ROLE_ADMIN", ALLOWED_ROLE));
        setField("adminAllowedRoles", Arrays.asList("ROLE_SUPER_ADMIN", ALLOWED_ROLE));
        setField("cacheKeyPrefix", "pc:");
        setField("coordinatorSyncTopic", "coordinator-sync-topic");
        setField("defaultLimit", 10);

        List<ProgramCoordinatorRoleEntity> roles = Arrays.asList(
                ProgramCoordinatorRoleEntity.builder().id(COORDINATOR_ROLE_ID).roleName(Constants.PROGRAM_COORDINATOR_KEY).roleCode("PC").isActive(true).build(),
                ProgramCoordinatorRoleEntity.builder().id(OTHER_ROLE_ID).roleName("Reviewer").roleCode("RV").isActive(true).build(),
                ProgramCoordinatorRoleEntity.builder().id(LEAD_TRAINER_ROLE_ID).roleName("National Lead Trainer").roleCode("NATIONAL_LEAD_TRAINER").isActive(true).build());
        when(programCoordinatorRoleRepository.findAll()).thenReturn(roles);
        service.loadRoles();

        // default: no cached profile unless overridden in a specific test
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(userUtilityService.getUsersDataFromUserIds(anyList(), anyList(), anyString())).thenReturn(new HashMap<>());

        mockAuthorizedActor();
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = ProgramCoordinatorServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    private void mockAuthorizedActor() {
        when(accessTokenValidator.fetchUserRolesFromToken(TOKEN))
                .thenReturn(Collections.singletonList(ALLOWED_ROLE));
        when(accessTokenValidator.fetchUserIdFromAccessToken(TOKEN))
                .thenReturn(UUID.randomUUID().toString());
    }

    private ProgramCoordinatorUpsertRequest upsertRequest(UUID userId, Short roleId, Short status) {
        ProgramCoordinatorUpsertRequest request = new ProgramCoordinatorUpsertRequest();
        request.setUserId(userId);
        request.setRoleId(roleId);
        request.setStatus(status);
        return request;
    }

    // ---------- upsert ----------

    @Test
    void upsert_noAccess_returnsForbidden() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_NONE"));

        SBApiResponse response = service.upsert("prog1", Collections.singletonList(upsertRequest(UUID.randomUUID(), COORDINATOR_ROLE_ID, Constants.ACTIVE_STATUS_PC)), "token");

        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
    }

    @Test
    void upsert_emptyRequests_returnsBadRequest() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_ADMIN"));

        SBApiResponse response = service.upsert("prog1", Collections.emptyList(), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.COORDINATOR_LIST_REQUIRED, response.getParams().getErrmsg());
    }

    @Test
    void upsert_nullUserId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_ADMIN"));

        SBApiResponse response = service.upsert("prog1",
                Collections.singletonList(upsertRequest(null, COORDINATOR_ROLE_ID, Constants.ACTIVE_STATUS_PC)), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ID_REQUIRED, response.getParams().getErrmsg());
    }

    @Test
    void upsert_invalidStatus_returnsBadRequest() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_ADMIN"));

        SBApiResponse response = service.upsert("prog1",
                Collections.singletonList(upsertRequest(UUID.randomUUID(), COORDINATOR_ROLE_ID, (short) 5)), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.INVALID_STATUS, response.getParams().getErrmsg());
    }

    @Test
    void upsert_activeMissingRoleId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_ADMIN"));

        SBApiResponse response = service.upsert("prog1",
                Collections.singletonList(upsertRequest(UUID.randomUUID(), null, Constants.ACTIVE_STATUS_PC)), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.ROLE_REQUIRED, response.getParams().getErrmsg());
    }

    @Test
    void upsert_activeInvalidRoleId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_ADMIN"));
        when(programCoordinatorRoleRepository.existsById(anyShort())).thenReturn(false);

        SBApiResponse response = service.upsert("prog1",
                Collections.singletonList(upsertRequest(UUID.randomUUID(), (short) 99, Constants.ACTIVE_STATUS_PC)), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().startsWith(Constants.INVALID_ROLE_ID));
    }

    @Test
    void upsert_duplicateUserId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_ADMIN"));
        when(programCoordinatorRoleRepository.existsById(anyShort())).thenReturn(true);

        UUID userId = UUID.randomUUID();
        SBApiResponse response = service.upsert("prog1",
                Arrays.asList(upsertRequest(userId, COORDINATOR_ROLE_ID, Constants.ACTIVE_STATUS_PC),
                        upsertRequest(userId, COORDINATOR_ROLE_ID, Constants.ACTIVE_STATUS_PC)), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().startsWith(Constants.DUPLICATE_COORDINATOR));
    }

    @Test
    void upsert_successAddAndRemove_pushesKafkaEvent() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_ADMIN"));
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(UUID.randomUUID().toString());
        when(programCoordinatorRoleRepository.existsById(anyShort())).thenReturn(true);
        when(programCoordinatorRepository.addOrResurrect(anyString(), any(UUID.class), anyShort(), any(), any(UUID.class))).thenReturn(1);
        when(programCoordinatorRepository.softRemove(anyString(), any(UUID.class), any(UUID.class))).thenReturn(1);

        UUID addUser = UUID.randomUUID();
        UUID removeUser = UUID.randomUUID();
        SBApiResponse response = service.upsert("prog1",
                Arrays.asList(upsertRequest(addUser, COORDINATOR_ROLE_ID, Constants.ACTIVE_STATUS_PC),
                        upsertRequest(removeUser, null, Constants.INACTIVE_STATUS_PC)), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        @SuppressWarnings("unchecked")
        Map<String, Object> result = (Map<String, Object>) response.get(Constants.RESPONSE);
        assertEquals(Collections.singletonList(addUser.toString()), result.get(Constants.ADDED_OR_UPDATED));
        assertEquals(Collections.singletonList(removeUser.toString()), result.get(Constants.REMOVED));
        verify(kafkaProducer, times(1)).push(eq("coordinator-sync-topic"), any());
    }

    @Test
    void upsert_noRowsAffected_doesNotPushKafkaEvent() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_ADMIN"));
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(UUID.randomUUID().toString());
        when(programCoordinatorRoleRepository.existsById(anyShort())).thenReturn(true);
        when(programCoordinatorRepository.addOrResurrect(anyString(), any(UUID.class), anyShort(), any(), any(UUID.class))).thenReturn(0);

        SBApiResponse response = service.upsert("prog1",
                Collections.singletonList(upsertRequest(UUID.randomUUID(), COORDINATOR_ROLE_ID, Constants.ACTIVE_STATUS_PC)), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(kafkaProducer, never()).push(anyString(), any());
    }

    @Test
    void upsert_exception_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenThrow(new RuntimeException("token failure"));

        SBApiResponse response = service.upsert("prog1",
                Collections.singletonList(upsertRequest(UUID.randomUUID(), COORDINATOR_ROLE_ID, Constants.ACTIVE_STATUS_PC)), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.INTERNAL_SERVER_ERROR, response.getParams().getErrmsg());
    }

    // ---------- list ----------

    @Test
    void list_emptyRequestPayload_returnsBadRequest() {
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST, new HashMap<>());

        SBApiResponse response = service.list("prog1", requestMap, "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.REQUEST_PAYLOAD_EMPTY, response.getParams().getErrmsg());
    }

    private ProgramCoordinatorListDto listDto(UUID userId, Short roleId, String roleName) {
        return new ProgramCoordinatorListDto(userId, roleId, roleName, Boolean.FALSE, UUID.randomUUID(), new java.util.Date(), new java.util.Date());
    }

    @Test
    void list_successWithoutRoleNames_defaultPaging() {
        Map<String, Object> innerRequest = new HashMap<>();
        innerRequest.put(Constants.OFFSET, 0);
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST, innerRequest);

        UUID userId = UUID.randomUUID();
        Page<ProgramCoordinatorListDto> page = new PageImpl<>(Collections.singletonList(listDto(userId, OTHER_ROLE_ID, "Reviewer")));
        when(programCoordinatorRepository.findCoordinators(eq("prog1"), any())).thenReturn(page);

        SBApiResponse response = service.list("prog1", requestMap, "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        @SuppressWarnings("unchecked")
        Map<String, Object> responseMap = (Map<String, Object>) response.get(Constants.RESPONSE);
        assertEquals(1L, responseMap.get(Constants.COUNT));
        assertEquals(10, responseMap.get(Constants.LIMIT));
    }

    @Test
    void list_successWithRoleNamesSortAndDirection() {
        Map<String, Object> innerRequest = new HashMap<>();
        innerRequest.put(Constants.LIMIT, 5);
        innerRequest.put(Constants.OFFSET, 0);
        innerRequest.put(Constants.SORT_BY_KEYWORD, "createdOn");
        innerRequest.put(Constants.SORT_DIRECTION, Constants.DESCENDING_ORDER);
        innerRequest.put(Constants.ROLE_NAME, Collections.singletonList("Reviewer"));
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST, innerRequest);

        UUID userId = UUID.randomUUID();
        Page<ProgramCoordinatorListDto> page = new PageImpl<>(Collections.singletonList(listDto(userId, OTHER_ROLE_ID, "Reviewer")));
        when(programCoordinatorRepository.findCoordinators(eq("prog1"), anyList(), any())).thenReturn(page);

        SBApiResponse response = service.list("prog1", requestMap, "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(programCoordinatorRepository).findCoordinators(eq("prog1"), anyList(), any());
    }

    @Test
    void list_withCachedProfile_populatesFirstNameAndEmail() throws Exception {
        Map<String, Object> innerRequest = new HashMap<>();
        innerRequest.put(Constants.OFFSET, 0);
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST, innerRequest);

        UUID userId = UUID.randomUUID();
        Page<ProgramCoordinatorListDto> page = new PageImpl<>(Collections.singletonList(listDto(userId, OTHER_ROLE_ID, "Reviewer")));
        when(programCoordinatorRepository.findCoordinators(eq("prog1"), any())).thenReturn(page);

        SearchUserApiContent profile = buildProfile("Jane", "jane@example.com");
        when(redisCacheMgr.getCache(Constants.PC_USER_PROFILE_CACHE_KEY + userId)).thenReturn(objectMapper.writeValueAsString(profile));

        SBApiResponse response = service.list("prog1", requestMap, "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        @SuppressWarnings("unchecked")
        Map<String, Object> responseMap = (Map<String, Object>) response.get(Constants.RESPONSE);
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> content = (List<Map<String, Object>>) responseMap.get(Constants.CONTENT);
        assertEquals("Jane", content.get(0).get(Constants.FIRST_NAME));
        assertEquals("jane@example.com", content.get(0).get(Constants.EMAIL));
    }

    @Test
    void list_cacheMiss_fetchesFromUserUtilityServiceAndCaches() {
        Map<String, Object> innerRequest = new HashMap<>();
        innerRequest.put(Constants.OFFSET, 0);
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST, innerRequest);

        UUID userId = UUID.randomUUID();
        Page<ProgramCoordinatorListDto> page = new PageImpl<>(Collections.singletonList(listDto(userId, OTHER_ROLE_ID, "Reviewer")));
        when(programCoordinatorRepository.findCoordinators(eq("prog1"), any())).thenReturn(page);

        SearchUserApiContent profile = buildProfile("John", "john@example.com");
        Map<String, Object> fetched = new HashMap<>();
        fetched.put(userId.toString(), profile);
        when(userUtilityService.getUsersDataFromUserIds(anyList(), anyList(), anyString())).thenReturn(fetched);

        SBApiResponse response = service.list("prog1", requestMap, "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(redisCacheMgr).putCache(Constants.PC_USER_PROFILE_CACHE_KEY + userId, profile, 3600);
    }

    @Test
    void list_exception_returnsInternalServerError() {
        Map<String, Object> innerRequest = new HashMap<>();
        innerRequest.put(Constants.OFFSET, 0);
        Map<String, Object> requestMap = new HashMap<>();
        requestMap.put(Constants.REQUEST, innerRequest);

        when(programCoordinatorRepository.findCoordinators(eq("prog1"), any())).thenThrow(new RuntimeException("db down"));

        SBApiResponse response = service.list("prog1", requestMap, "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().startsWith(Constants.PROGRAM_COORDINATOR_LIST_EXCEPTION));
    }

    private SearchUserApiContent buildProfile(String firstName, String email) {
        SearchUserApiContent profile = new SearchUserApiContent();
        SunbirdUserProfileDetail profileDetail = new SunbirdUserProfileDetail();
        Map<String, Object> personalDetails = new HashMap<>();
        personalDetails.put("firstname", firstName);
        personalDetails.put(Constants.PRIMARY_EMAIL, email);
        profileDetail.setPersonalDetails(personalDetails);
        profile.setProfileDetails(profileDetail);
        return profile;
    }

    // ---------- getProgramCoordinator ----------

    @Test
    void getProgramCoordinator_noCoordinators_returnsBadRequestFailed() {
        when(programCoordinatorRepository.findActiveByProgramId("prog1")).thenReturn(Collections.emptyList());

        SBApiResponse response = service.getProgramCoordinator("prog1", "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals(Collections.emptyList(), response.getResult().get(Constants.COORDINATORS));
    }

    @Test
    void getProgramCoordinator_success_withProfile() throws Exception {
        UUID userId = UUID.randomUUID();
        ProgramCoordinatorEntity entity = ProgramCoordinatorEntity.builder()
                .programId("prog1").userId(userId).roleId(OTHER_ROLE_ID).status(Constants.ACTIVE_STATUS_PC).build();
        when(programCoordinatorRepository.findActiveByProgramId("prog1")).thenReturn(Collections.singletonList(entity));

        SearchUserApiContent profile = buildProfile("Amy", "amy@example.com");
        when(redisCacheMgr.getCache(Constants.PC_USER_PROFILE_CACHE_KEY + userId)).thenReturn(objectMapper.writeValueAsString(profile));

        SBApiResponse response = service.getProgramCoordinator("prog1", "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> coordinators = (List<Map<String, Object>>) response.getResult().get(Constants.COORDINATORS);
        assertEquals(1, coordinators.size());
        assertEquals("Reviewer", coordinators.get(0).get(Constants.TRAINER_TYPE));
        assertEquals("Amy", coordinators.get(0).get(Constants.FIRST_NAME));
    }

    @Test
    void getProgramCoordinator_exception_returnsInternalServerError() {
        when(programCoordinatorRepository.findActiveByProgramId("prog1")).thenThrow(new RuntimeException("db error"));

        SBApiResponse response = service.getProgramCoordinator("prog1", "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------- getCoordinatorRoles ----------

    @Test
    void getCoordinatorRoles_noAccess_returnsForbidden() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_NONE"));

        SBApiResponse response = service.getCoordinatorRoles("token");

        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
    }

    @Test
    void getCoordinatorRoles_success_excludesProgramCoordinatorRole() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_ADMIN"));

        SBApiResponse response = service.getCoordinatorRoles("token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> roles = (List<Map<String, Object>>) response.getResult().get(Constants.ROLES);
        assertEquals(2, roles.size());
        List<Object> roleNames = roles.stream().map(r -> r.get(Constants.ROLE_NAME)).collect(java.util.stream.Collectors.toList());
        assertTrue(roleNames.contains("Reviewer"));
        assertTrue(roleNames.contains("National Lead Trainer"));
    }

    // ---------- upsertByAdmin ----------

    @Test
    void upsertByAdmin_noAccess_returnsForbidden() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_NONE"));

        SBApiResponse response = service.upsertByAdmin("prog1",
                Collections.singletonList(upsertRequest(UUID.randomUUID(), COORDINATOR_ROLE_ID, Constants.ACTIVE_STATUS_PC)), "token");

        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
    }

    @Test
    void upsertByAdmin_emptyRequests_returnsBadRequest() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_SUPER_ADMIN"));

        SBApiResponse response = service.upsertByAdmin("prog1", Collections.emptyList(), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.COORDINATOR_LIST_REQUIRED, response.getParams().getErrmsg());
    }

    @Test
    void upsertByAdmin_nullUserId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_SUPER_ADMIN"));

        SBApiResponse response = service.upsertByAdmin("prog1",
                Collections.singletonList(upsertRequest(null, COORDINATOR_ROLE_ID, Constants.ACTIVE_STATUS_PC)), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.USER_ID_REQUIRED, response.getParams().getErrmsg());
    }

    @Test
    void upsertByAdmin_invalidRoleId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_SUPER_ADMIN"));
        when(programCoordinatorRoleRepository.existsById(anyShort())).thenReturn(false);

        SBApiResponse response = service.upsertByAdmin("prog1",
                Collections.singletonList(upsertRequest(UUID.randomUUID(), (short) 77, Constants.ACTIVE_STATUS_PC)), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().startsWith(Constants.INVALID_ROLE_ID));
    }

    @Test
    void upsertByAdmin_duplicateUserId_returnsBadRequest() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_SUPER_ADMIN"));

        UUID userId = UUID.randomUUID();
        SBApiResponse response = service.upsertByAdmin("prog1",
                Arrays.asList(upsertRequest(userId, null, Constants.ACTIVE_STATUS_PC),
                        upsertRequest(userId, null, Constants.ACTIVE_STATUS_PC)), "token");

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertTrue(response.getParams().getErrmsg().startsWith(Constants.DUPLICATE_COORDINATOR));
    }

    @Test
    void upsertByAdmin_successWithDefaults_usesDefaultStatusAndRole() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_SUPER_ADMIN"));
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(UUID.randomUUID().toString());
        when(programCoordinatorRepository.addOrResurrect(anyString(), any(UUID.class), eq(COORDINATOR_ROLE_ID), any(), any(UUID.class))).thenReturn(1);

        UUID userId = UUID.randomUUID();
        ProgramCoordinatorUpsertRequest request = upsertRequest(userId, null, null);

        SBApiResponse response = service.upsertByAdmin("prog1", Collections.singletonList(request), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        verify(programCoordinatorRepository).addOrResurrect(eq("prog1"), eq(userId), eq(COORDINATOR_ROLE_ID), any(), any(UUID.class));
        verify(kafkaProducer, times(1)).push(eq("coordinator-sync-topic"), any());
    }

    @Test
    void upsertByAdmin_successInactive_removesCoordinator() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_SUPER_ADMIN"));
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenReturn(UUID.randomUUID().toString());
        when(programCoordinatorRepository.softRemove(anyString(), any(UUID.class), any(UUID.class))).thenReturn(1);

        UUID userId = UUID.randomUUID();
        SBApiResponse response = service.upsertByAdmin("prog1",
                Collections.singletonList(upsertRequest(userId, null, Constants.INACTIVE_STATUS_PC)), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        @SuppressWarnings("unchecked")
        Map<String, Object> result = (Map<String, Object>) response.get(Constants.RESPONSE);
        assertEquals(Collections.singletonList(userId.toString()), result.get(Constants.REMOVED));
    }

    @Test
    void upsertByAdmin_validationException_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenThrow(new RuntimeException("token failure"));

        SBApiResponse response = service.upsertByAdmin("prog1",
                Collections.singletonList(upsertRequest(UUID.randomUUID(), COORDINATOR_ROLE_ID, Constants.ACTIVE_STATUS_PC)), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.INTERNAL_SERVER_ERROR, response.getParams().getErrmsg());
    }

    @Test
    void upsertByAdmin_processingException_returnsInternalServerError() {
        when(accessTokenValidator.fetchUserRolesFromToken(anyString())).thenReturn(Collections.singletonList("ROLE_SUPER_ADMIN"));
        when(programCoordinatorRoleRepository.existsById(anyShort())).thenReturn(true);
        when(accessTokenValidator.fetchUserIdFromAccessToken(anyString())).thenThrow(new RuntimeException("actor id parse failure"));

        SBApiResponse response = service.upsertByAdmin("prog1",
                Collections.singletonList(upsertRequest(UUID.randomUUID(), COORDINATOR_ROLE_ID, Constants.ACTIVE_STATUS_PC)), "token");

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    private Map<String, Object> listRequestBody() {
        Map<String, Object> innerRequest = new HashMap<>();
        innerRequest.put(Constants.LIMIT, 20);
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put(Constants.REQUEST, innerRequest);
        return requestBody;
    }

    private ProgramCoordinatorUpsertRequest activeRequest(UUID userId, Short roleId, Boolean isCoTrainer) {
        ProgramCoordinatorUpsertRequest request = new ProgramCoordinatorUpsertRequest();
        request.setUserId(userId);
        request.setRoleId(roleId);
        request.setStatus(Constants.ACTIVE_STATUS_PC);
        request.setIsCoTrainer(isCoTrainer);
        return request;
    }

    @Test
    void upsert_storesIsCoTrainerTrueWhenProvided() {
        UUID userId = UUID.randomUUID();
        when(programCoordinatorRoleRepository.existsById(LEAD_TRAINER_ROLE_ID)).thenReturn(true);
        when(programCoordinatorRepository.addOrResurrect(
                eq(PROGRAM_ID), eq(userId), eq(LEAD_TRAINER_ROLE_ID), eq(Boolean.TRUE), any(UUID.class)))
                .thenReturn(1);

        SBApiResponse response = service.upsert(PROGRAM_ID,
                Collections.singletonList(activeRequest(userId, LEAD_TRAINER_ROLE_ID, true)), TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(programCoordinatorRepository).addOrResurrect(
                eq(PROGRAM_ID), eq(userId), eq(LEAD_TRAINER_ROLE_ID), eq(Boolean.TRUE), any(UUID.class));

        Map<String, Object> result = (Map<String, Object>) response.get(Constants.RESPONSE);
        assertTrue(((List<String>) result.get(Constants.ADDED_OR_UPDATED)).contains(userId.toString()));
    }

    @Test
    void upsert_sendsAddedNotificationWithRoleNameAndProgramName() {
        UUID userId = UUID.randomUUID();
        when(programCoordinatorRoleRepository.existsById(LEAD_TRAINER_ROLE_ID)).thenReturn(true);
        when(programCoordinatorRepository.addOrResurrect(
                eq(PROGRAM_ID), eq(userId), eq(LEAD_TRAINER_ROLE_ID), eq(Boolean.FALSE), any(UUID.class)))
                .thenReturn(1);

        Map<String, Object> programContent = new HashMap<>();
        programContent.put(Constants.NAME, "Sample Blended Program");
        when(contentService.readContentFromCache(eq(PROGRAM_ID), anyList())).thenReturn(programContent);

        SBApiResponse response = service.upsert(PROGRAM_ID,
                Collections.singletonList(activeRequest(userId, LEAD_TRAINER_ROLE_ID, null)), TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());

        ArgumentCaptor<Map<String, Object>> messageCaptor = ArgumentCaptor.forClass(Map.class);
        verify(notificationTriggerService).sendNotification(
                eq(Constants.PROGRAM_COORDINATOR_ADDED), eq(Constants.ENGAGEMENT),
                eq(Collections.singletonList(userId.toString())), messageCaptor.capture());

        Map<String, Object> message = messageCaptor.getValue();
        Map<String, String> placeholders = (Map<String, String>) message.get(Constants.PLACE_HOLDERS);
        assertEquals("Sample Blended Program", placeholders.get(Constants.TITLE));
        assertEquals("National Lead Trainer", placeholders.get(Constants.ROLE_NAME));

        Map<String, Object> data = (Map<String, Object>) message.get(Constants.DATA);
        assertEquals(PROGRAM_ID, data.get(Constants.PROGRAM_ID));
    }

    @Test
    void upsert_skipsNotificationWhenRoleNameCannotBeResolved() {
        UUID userId = UUID.randomUUID();
        Short unknownRoleId = 999;
        when(programCoordinatorRoleRepository.existsById(unknownRoleId)).thenReturn(true);
        when(programCoordinatorRepository.addOrResurrect(
                eq(PROGRAM_ID), eq(userId), eq(unknownRoleId), eq(Boolean.FALSE), any(UUID.class)))
                .thenReturn(1);

        SBApiResponse response = service.upsert(PROGRAM_ID,
                Collections.singletonList(activeRequest(userId, unknownRoleId, null)), TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(notificationTriggerService, never()).sendNotification(
                anyString(), anyString(), anyList(), any());
    }

    @Test
    void upsert_swallowsExceptionFromNotificationLookup() {
        UUID userId = UUID.randomUUID();
        when(programCoordinatorRoleRepository.existsById(LEAD_TRAINER_ROLE_ID)).thenReturn(true);
        when(programCoordinatorRepository.addOrResurrect(
                eq(PROGRAM_ID), eq(userId), eq(LEAD_TRAINER_ROLE_ID), eq(Boolean.FALSE), any(UUID.class)))
                .thenReturn(1);

        when(contentService.readContentFromCache(eq(PROGRAM_ID), anyList()))
                .thenThrow(new RuntimeException("content service down"));

        SBApiResponse response = service.upsert(PROGRAM_ID,
                Collections.singletonList(activeRequest(userId, LEAD_TRAINER_ROLE_ID, null)), TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(notificationTriggerService, never()).sendNotification(
                anyString(), anyString(), anyList(), any());
    }

    @Test
    void upsert_doesNotSendNotificationWhenNoRowsAffected() {
        UUID userId = UUID.randomUUID();
        when(programCoordinatorRoleRepository.existsById(LEAD_TRAINER_ROLE_ID)).thenReturn(true);
        when(programCoordinatorRepository.addOrResurrect(
                eq(PROGRAM_ID), eq(userId), eq(LEAD_TRAINER_ROLE_ID), eq(Boolean.FALSE), any(UUID.class)))
                .thenReturn(0);

        SBApiResponse response = service.upsert(PROGRAM_ID,
                Collections.singletonList(activeRequest(userId, LEAD_TRAINER_ROLE_ID, null)), TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(notificationTriggerService, never()).sendNotification(
                anyString(), anyString(), anyList(), any());
    }

    @Test
    void upsert_defaultsIsCoTrainerToFalseWhenOmitted() {
        UUID userId = UUID.randomUUID();
        when(programCoordinatorRoleRepository.existsById(LEAD_TRAINER_ROLE_ID)).thenReturn(true);
        when(programCoordinatorRepository.addOrResurrect(
                eq(PROGRAM_ID), eq(userId), eq(LEAD_TRAINER_ROLE_ID), eq(Boolean.FALSE), any(UUID.class)))
                .thenReturn(1);

        SBApiResponse response = service.upsert(PROGRAM_ID,
                Collections.singletonList(activeRequest(userId, LEAD_TRAINER_ROLE_ID, null)), TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(programCoordinatorRepository).addOrResurrect(
                eq(PROGRAM_ID), eq(userId), eq(LEAD_TRAINER_ROLE_ID), eq(Boolean.FALSE), any(UUID.class));
    }

    @Test
    void upsert_resolvesRoleNameFromRoleCode() {
        UUID userId = UUID.randomUUID();
        ProgramCoordinatorUpsertRequest request = new ProgramCoordinatorUpsertRequest();
        request.setUserId(userId);
        request.setRoleName("NATIONAL_LEAD_TRAINER");
        request.setStatus(Constants.ACTIVE_STATUS_PC);

        when(programCoordinatorRepository.addOrResurrect(
                eq(PROGRAM_ID), eq(userId), eq(LEAD_TRAINER_ROLE_ID), eq(Boolean.FALSE), any(UUID.class)))
                .thenReturn(1);

        SBApiResponse response = service.upsert(PROGRAM_ID, Collections.singletonList(request), TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(programCoordinatorRepository).addOrResurrect(
                eq(PROGRAM_ID), eq(userId), eq(LEAD_TRAINER_ROLE_ID), eq(Boolean.FALSE), any(UUID.class));
    }

    @Test
    void upsert_rejectsHumanReadableRoleName() {
        UUID userId = UUID.randomUUID();
        ProgramCoordinatorUpsertRequest request = new ProgramCoordinatorUpsertRequest();
        request.setUserId(userId);
        request.setRoleName("National Lead Trainer");
        request.setStatus(Constants.ACTIVE_STATUS_PC);

        SBApiResponse response = service.upsert(PROGRAM_ID, Collections.singletonList(request), TOKEN);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        verify(programCoordinatorRepository, never()).addOrResurrect(
                anyString(), any(UUID.class), anyShort(), any(), any(UUID.class));
    }

    @Test
    void upsert_softRemove_neverTouchesIsCoTrainer() {
        UUID userId = UUID.randomUUID();
        ProgramCoordinatorUpsertRequest request = new ProgramCoordinatorUpsertRequest();
        request.setUserId(userId);
        request.setStatus(Constants.INACTIVE_STATUS_PC);

        when(programCoordinatorRepository.softRemove(eq(PROGRAM_ID), eq(userId), any(UUID.class)))
                .thenReturn(1);

        SBApiResponse response = service.upsert(PROGRAM_ID, Collections.singletonList(request), TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(programCoordinatorRepository, never()).addOrResurrect(
                anyString(), any(UUID.class), anyShort(), any(), any(UUID.class));
    }

    @Test
    void upsert_forbiddenWhenActorLacksAllowedRole() {
        when(accessTokenValidator.fetchUserRolesFromToken(TOKEN))
                .thenReturn(Collections.singletonList("SOME_OTHER_ROLE"));

        SBApiResponse response = service.upsert(PROGRAM_ID,
                Collections.singletonList(activeRequest(UUID.randomUUID(), LEAD_TRAINER_ROLE_ID, true)), TOKEN);

        assertEquals(HttpStatus.FORBIDDEN, response.getResponseCode());
        verify(programCoordinatorRepository, never()).addOrResurrect(
                anyString(), any(UUID.class), anyShort(), any(), any(UUID.class));
    }

    @Test
    void upsertByAdmin_defaultsIsCoTrainerToFalseAndRoleToDefaultWhenOmitted() {
        UUID userId = UUID.randomUUID();
        ProgramCoordinatorUpsertRequest request = new ProgramCoordinatorUpsertRequest();
        request.setUserId(userId);
        request.setStatus(Constants.ACTIVE_STATUS_PC);

        when(programCoordinatorRepository.addOrResurrect(
                eq(PROGRAM_ID), eq(userId), eq(BASE_ROLE_ID), eq(Boolean.FALSE), any(UUID.class)))
                .thenReturn(1);

        SBApiResponse response = service.upsertByAdmin(PROGRAM_ID, Collections.singletonList(request), TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(programCoordinatorRepository).addOrResurrect(
                eq(PROGRAM_ID), eq(userId), eq(BASE_ROLE_ID), eq(Boolean.FALSE), any(UUID.class));
    }

    @Test
    void upsertByAdmin_passesThroughExplicitIsCoTrainerTrue() {
        UUID userId = UUID.randomUUID();
        ProgramCoordinatorUpsertRequest request = activeRequest(userId, LEAD_TRAINER_ROLE_ID, true);

        when(programCoordinatorRoleRepository.existsById(LEAD_TRAINER_ROLE_ID)).thenReturn(true);
        when(programCoordinatorRepository.addOrResurrect(
                eq(PROGRAM_ID), eq(userId), eq(LEAD_TRAINER_ROLE_ID), eq(Boolean.TRUE), any(UUID.class)))
                .thenReturn(1);

        SBApiResponse response = service.upsertByAdmin(PROGRAM_ID, Collections.singletonList(request), TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(programCoordinatorRepository).addOrResurrect(
                eq(PROGRAM_ID), eq(userId), eq(LEAD_TRAINER_ROLE_ID), eq(Boolean.TRUE), any(UUID.class));
    }

    @Test
    void list_mapsIsCoTrainerFlagForEachCoordinator() {
        UUID coTrainerUser = UUID.randomUUID();
        UUID nonCoTrainerUser = UUID.randomUUID();

        ProgramCoordinatorListDto coTrainer = new ProgramCoordinatorListDto(
                coTrainerUser, LEAD_TRAINER_ROLE_ID, "National Lead Trainer", true,
                UUID.randomUUID(), null, null);
        ProgramCoordinatorListDto nonCoTrainer = new ProgramCoordinatorListDto(
                nonCoTrainerUser, LEAD_TRAINER_ROLE_ID, "National Lead Trainer", false,
                UUID.randomUUID(), null, null);

        Page<ProgramCoordinatorListDto> page = new PageImpl<>(Arrays.asList(coTrainer, nonCoTrainer));

        when(programCoordinatorRepository.findCoordinators(eq(PROGRAM_ID), any(Pageable.class)))
                .thenReturn(page);
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(userUtilityService.getUsersDataFromUserIds(anyList(), anyList(), eq(TOKEN)))
                .thenReturn(Collections.emptyMap());

        Map<String, Object> requestBody = listRequestBody();

        SBApiResponse response = service.list(PROGRAM_ID, requestBody, TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        Map<String, Object> result = (Map<String, Object>) response.get(Constants.RESPONSE);
        List<Map<String, Object>> content = (List<Map<String, Object>>) result.get(Constants.CONTENT);

        Map<String, Object> coTrainerEntry = content.stream()
                .filter(m -> coTrainerUser.equals(m.get(Constants.USER_ID)))
                .findFirst().orElseThrow(() -> new AssertionError("co-trainer entry missing"));
        Map<String, Object> nonCoTrainerEntry = content.stream()
                .filter(m -> nonCoTrainerUser.equals(m.get(Constants.USER_ID)))
                .findFirst().orElseThrow(() -> new AssertionError("non-co-trainer entry missing"));

        assertEquals(Boolean.TRUE, coTrainerEntry.get(Constants.IS_CO_TRAINER));
        assertEquals(Boolean.FALSE, nonCoTrainerEntry.get(Constants.IS_CO_TRAINER));
    }

    @Test
    void list_defaultsIsCoTrainerToFalseWhenNullInDto() {
        UUID userId = UUID.randomUUID();

        ProgramCoordinatorListDto dtoWithNullFlag = new ProgramCoordinatorListDto(
                userId, LEAD_TRAINER_ROLE_ID, "National Lead Trainer", null,
                UUID.randomUUID(), null, null);

        Page<ProgramCoordinatorListDto> page = new PageImpl<>(Collections.singletonList(dtoWithNullFlag));

        when(programCoordinatorRepository.findCoordinators(eq(PROGRAM_ID), any(Pageable.class)))
                .thenReturn(page);
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(userUtilityService.getUsersDataFromUserIds(anyList(), anyList(), eq(TOKEN)))
                .thenReturn(Collections.emptyMap());

        Map<String, Object> requestBody = listRequestBody();

        SBApiResponse response = service.list(PROGRAM_ID, requestBody, TOKEN);

        Map<String, Object> result = (Map<String, Object>) response.get(Constants.RESPONSE);
        List<Map<String, Object>> content = (List<Map<String, Object>>) result.get(Constants.CONTENT);

        assertFalse(content.isEmpty());
        assertEquals(Boolean.FALSE, content.get(0).get(Constants.IS_CO_TRAINER));
    }

    @Test
    void list_filtersToRequestedRecordsWhenUserIdsProvided() {
        UUID targetUserId = UUID.randomUUID();

        ProgramCoordinatorListDto dto = new ProgramCoordinatorListDto(
                targetUserId, LEAD_TRAINER_ROLE_ID, "National Lead Trainer", true,
                UUID.randomUUID(), null, null);

        when(programCoordinatorRepository.findCoordinatorsByUserIds(
                eq(PROGRAM_ID), eq(Collections.singletonList(targetUserId))))
                .thenReturn(Collections.singletonList(dto));
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(userUtilityService.getUsersDataFromUserIds(anyList(), anyList(), eq(TOKEN)))
                .thenReturn(Collections.emptyMap());

        Map<String, Object> requestBody = listRequestBody();
        ((Map<String, Object>) requestBody.get(Constants.REQUEST))
                .put(Constants.USER_IDS, Collections.singletonList(targetUserId.toString()));

        SBApiResponse response = service.list(PROGRAM_ID, requestBody, TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        Map<String, Object> result = (Map<String, Object>) response.get(Constants.RESPONSE);
        List<Map<String, Object>> content = (List<Map<String, Object>>) result.get(Constants.CONTENT);

        assertEquals(1, content.size());
        assertEquals(targetUserId, content.get(0).get(Constants.USER_ID));
        assertEquals(Boolean.TRUE, content.get(0).get(Constants.IS_CO_TRAINER));
        assertEquals(1L, result.get(Constants.COUNT));

        verify(programCoordinatorRepository, never()).findCoordinators(anyString(), any(Pageable.class));
    }

    @Test
    void list_emptyContentWhenNoUserIdsMatch() {
        UUID targetUserId = UUID.randomUUID();

        when(programCoordinatorRepository.findCoordinatorsByUserIds(
                eq(PROGRAM_ID), eq(Collections.singletonList(targetUserId))))
                .thenReturn(Collections.emptyList());

        Map<String, Object> requestBody = listRequestBody();
        ((Map<String, Object>) requestBody.get(Constants.REQUEST))
                .put(Constants.USER_IDS, Collections.singletonList(targetUserId.toString()));

        SBApiResponse response = service.list(PROGRAM_ID, requestBody, TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        Map<String, Object> result = (Map<String, Object>) response.get(Constants.RESPONSE);
        List<Map<String, Object>> content = (List<Map<String, Object>>) result.get(Constants.CONTENT);

        assertTrue(content.isEmpty());
        assertEquals(0L, result.get(Constants.COUNT));
    }

    @Test
    void list_badRequestWhenAUserIdIsNotAValidUuid() {
        Map<String, Object> requestBody = listRequestBody();
        ((Map<String, Object>) requestBody.get(Constants.REQUEST))
                .put(Constants.USER_IDS, Collections.singletonList("not-a-uuid"));

        SBApiResponse response = service.list(PROGRAM_ID, requestBody, TOKEN);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        verify(programCoordinatorRepository, never()).findCoordinatorsByUserIds(anyString(), anyList());
    }

    @Test
    void list_badRequestWhenAnyUserIdInTheListIsInvalid() {
        Map<String, Object> requestBody = listRequestBody();
        ((Map<String, Object>) requestBody.get(Constants.REQUEST))
                .put(Constants.USER_IDS, Arrays.asList(UUID.randomUUID().toString(), "still-not-a-uuid"));

        SBApiResponse response = service.list(PROGRAM_ID, requestBody, TOKEN);

        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        verify(programCoordinatorRepository, never()).findCoordinatorsByUserIds(anyString(), anyList());
    }

    @Test
    void list_returnsMultipleRecordsWhenMultipleUserIdsProvided() {
        UUID firstUserId = UUID.randomUUID();
        UUID secondUserId = UUID.randomUUID();

        ProgramCoordinatorListDto first = new ProgramCoordinatorListDto(
                firstUserId, LEAD_TRAINER_ROLE_ID, "National Lead Trainer", true,
                UUID.randomUUID(), null, null);
        ProgramCoordinatorListDto second = new ProgramCoordinatorListDto(
                secondUserId, BASE_ROLE_ID, Constants.PROGRAM_COORDINATOR_KEY, false,
                UUID.randomUUID(), null, null);

        when(programCoordinatorRepository.findCoordinatorsByUserIds(
                eq(PROGRAM_ID), eq(Arrays.asList(firstUserId, secondUserId))))
                .thenReturn(Arrays.asList(first, second));
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(userUtilityService.getUsersDataFromUserIds(anyList(), anyList(), eq(TOKEN)))
                .thenReturn(Collections.emptyMap());

        Map<String, Object> requestBody = listRequestBody();
        ((Map<String, Object>) requestBody.get(Constants.REQUEST))
                .put(Constants.USER_IDS, Arrays.asList(firstUserId.toString(), secondUserId.toString()));

        SBApiResponse response = service.list(PROGRAM_ID, requestBody, TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        Map<String, Object> result = (Map<String, Object>) response.get(Constants.RESPONSE);
        List<Map<String, Object>> content = (List<Map<String, Object>>) result.get(Constants.CONTENT);

        assertEquals(2, content.size());
        assertEquals(2L, result.get(Constants.COUNT));
    }

    @Test
    void list_emptyUserIdsListFallsBackToGeneralPaginatedList() {
        ProgramCoordinatorListDto dto = new ProgramCoordinatorListDto(
                UUID.randomUUID(), LEAD_TRAINER_ROLE_ID, "National Lead Trainer", false,
                UUID.randomUUID(), null, null);

        when(programCoordinatorRepository.findCoordinators(eq(PROGRAM_ID), any(Pageable.class)))
                .thenReturn(new PageImpl<>(Collections.singletonList(dto)));
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(userUtilityService.getUsersDataFromUserIds(anyList(), anyList(), eq(TOKEN)))
                .thenReturn(Collections.emptyMap());

        Map<String, Object> requestBody = listRequestBody();
        ((Map<String, Object>) requestBody.get(Constants.REQUEST))
                .put(Constants.USER_IDS, Collections.emptyList());

        SBApiResponse response = service.list(PROGRAM_ID, requestBody, TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(programCoordinatorRepository).findCoordinators(eq(PROGRAM_ID), any(Pageable.class));
        verify(programCoordinatorRepository, never()).findCoordinatorsByUserIds(anyString(), anyList());
    }

    @Test
    void list_userIdsFilterTakesPrecedenceOverRoleNames() {
        UUID targetUserId = UUID.randomUUID();

        ProgramCoordinatorListDto dto = new ProgramCoordinatorListDto(
                targetUserId, LEAD_TRAINER_ROLE_ID, "National Lead Trainer", true,
                UUID.randomUUID(), null, null);

        when(programCoordinatorRepository.findCoordinatorsByUserIds(
                eq(PROGRAM_ID), eq(Collections.singletonList(targetUserId))))
                .thenReturn(Collections.singletonList(dto));
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(userUtilityService.getUsersDataFromUserIds(anyList(), anyList(), eq(TOKEN)))
                .thenReturn(Collections.emptyMap());

        Map<String, Object> requestBody = listRequestBody();
        Map<String, Object> innerRequest = (Map<String, Object>) requestBody.get(Constants.REQUEST);
        innerRequest.put(Constants.USER_IDS, Collections.singletonList(targetUserId.toString()));
        innerRequest.put(Constants.ROLE_NAME, Collections.singletonList("National Lead Trainer"));

        SBApiResponse response = service.list(PROGRAM_ID, requestBody, TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        verify(programCoordinatorRepository).findCoordinatorsByUserIds(
                PROGRAM_ID, Collections.singletonList(targetUserId));
        verify(programCoordinatorRepository, never())
                .findCoordinators(anyString(), anyList(), any(Pageable.class));
    }

    @Test
    void getProgramCoordinator_mapsIsCoTrainerFromEntity() {
        ProgramCoordinatorEntity coordinator = ProgramCoordinatorEntity.builder()
                .programId(PROGRAM_ID)
                .userId(UUID.randomUUID())
                .roleId(LEAD_TRAINER_ROLE_ID)
                .status(Constants.ACTIVE_STATUS_PC)
                .isCoTrainer(true)
                .build();

        when(programCoordinatorRepository.findActiveByProgramId(PROGRAM_ID))
                .thenReturn(Collections.singletonList(coordinator));
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(userUtilityService.getUsersDataFromUserIds(anyList(), anyList(), eq(TOKEN)))
                .thenReturn(Collections.emptyMap());

        SBApiResponse response = service.getProgramCoordinator(PROGRAM_ID, TOKEN);

        assertEquals(HttpStatus.OK, response.getResponseCode());
        List<Map<String, Object>> coordinators =
                (List<Map<String, Object>>) response.getResult().get(Constants.COORDINATORS);

        assertEquals(Boolean.TRUE, coordinators.get(0).get(Constants.IS_CO_TRAINER));
    }
}
