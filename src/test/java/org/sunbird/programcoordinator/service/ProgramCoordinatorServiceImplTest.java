package org.sunbird.programcoordinator.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.http.HttpStatus;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.model.SearchUserApiContent;
import org.sunbird.common.model.SunbirdUserProfileDetail;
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

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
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

class ProgramCoordinatorServiceImplTest {

    @Mock private ProgramCoordinatorRepository programCoordinatorRepository;
    @Mock private ProgramCoordinatorRoleRepository programCoordinatorRoleRepository;
    @Mock private AccessTokenValidator accessTokenValidator;
    @Mock private RedisCacheMgr redisCacheMgr;
    @Mock private Producer kafkaProducer;
    @Mock private UserUtilityService userUtilityService;

    private ObjectMapper objectMapper;
    private ProgramCoordinatorServiceImpl service;

    private static final Short COORDINATOR_ROLE_ID = 1;
    private static final Short OTHER_ROLE_ID = 2;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        objectMapper = new ObjectMapper();

        service = new ProgramCoordinatorServiceImpl(programCoordinatorRepository, programCoordinatorRoleRepository,
                accessTokenValidator, redisCacheMgr, kafkaProducer, objectMapper, userUtilityService);

        setField("sortableFields", Arrays.asList("createdOn", "updatedOn"));
        setField("allowedRoles", Collections.singletonList("ROLE_ADMIN"));
        setField("adminAllowedRoles", Collections.singletonList("ROLE_SUPER_ADMIN"));
        setField("cacheKeyPrefix", "pc:");
        setField("coordinatorSyncTopic", "coordinator-sync-topic");
        setField("defaultLimit", 10);

        List<ProgramCoordinatorRoleEntity> roles = Arrays.asList(
                ProgramCoordinatorRoleEntity.builder().id(COORDINATOR_ROLE_ID).roleName(Constants.PROGRAM_COORDINATOR_KEY).roleCode("PC").isActive(true).build(),
                ProgramCoordinatorRoleEntity.builder().id(OTHER_ROLE_ID).roleName("Reviewer").roleCode("RV").isActive(true).build());
        when(programCoordinatorRoleRepository.findAll()).thenReturn(roles);
        service.loadRoles();

        // default: no cached profile unless overridden in a specific test
        when(redisCacheMgr.getCache(anyString())).thenReturn(null);
        when(userUtilityService.getUsersDataFromUserIds(anyList(), anyList(), anyString())).thenReturn(new HashMap<>());
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = ProgramCoordinatorServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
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
        assertEquals(Constants.ROLE_ID_REQUIRED, response.getParams().getErrmsg());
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
        when(programCoordinatorRepository.addOrResurrect(anyString(), any(UUID.class), anyShort(), any(UUID.class))).thenReturn(1);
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
        when(programCoordinatorRepository.addOrResurrect(anyString(), any(UUID.class), anyShort(), any(UUID.class))).thenReturn(0);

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
        return new ProgramCoordinatorListDto(userId, roleId, roleName, UUID.randomUUID(), new java.util.Date(), new java.util.Date());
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
    void list_cacheMiss_fetchesFromUserUtilityServiceAndCaches() throws Exception {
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
        verify(redisCacheMgr).putCache(eq(Constants.PC_USER_PROFILE_CACHE_KEY + userId), eq(profile), eq(3600));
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
        assertEquals(1, roles.size());
        assertEquals("Reviewer", roles.get(0).get(Constants.ROLE_NAME));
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
        when(programCoordinatorRepository.addOrResurrect(anyString(), any(UUID.class), eq(COORDINATOR_ROLE_ID), any(UUID.class))).thenReturn(1);

        UUID userId = UUID.randomUUID();
        ProgramCoordinatorUpsertRequest request = upsertRequest(userId, null, null);

        SBApiResponse response = service.upsertByAdmin("prog1", Collections.singletonList(request), "token");

        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(Constants.SUCCESSFUL, response.getParams().getStatus());
        verify(programCoordinatorRepository).addOrResurrect(eq("prog1"), eq(userId), eq(COORDINATOR_ROLE_ID), any(UUID.class));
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
}
