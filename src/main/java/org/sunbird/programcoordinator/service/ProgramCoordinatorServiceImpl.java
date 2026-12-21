package org.sunbird.programcoordinator.service;

import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.model.SearchUserApiContent;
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

import javax.annotation.PostConstruct;

import static org.sunbird.common.util.Constants.*;

@Service
public class ProgramCoordinatorServiceImpl implements ProgramCoordinatorService {

    private final Logger logger = LoggerFactory.getLogger(getClass().getName());

    @Value("#{'${program.coordinator.sortable.fields}'.split(',')}")
    private List<String> sortableFields;

    @Value("#{'${program.coordinator.allowed.roles}'.split(',')}")
    private List<String> allowedRoles;

    @Value("${program.coordinator.cache.key.prefix}")
    private String cacheKeyPrefix;

    @Value("${program.coordinator.sync.topic}")
    private String coordinatorSyncTopic;

    private Map<Short, String> roleMap;

    private Map<String, Short> roleCodeToIdMap;

    @Value("#{'${program.coordinator.admin.allowed.roles}'.split(',')}")
    private List<String> adminAllowedRoles;

    @Value("${program.coordinator.default.limit}")
    private int defaultLimit;

    private Short defaultProgramCoordinatorRoleId;


    private ProgramCoordinatorRepository programCoordinatorRepository;
    private ProgramCoordinatorRoleRepository programCoordinatorRoleRepository;
    private AccessTokenValidator accessTokenValidator;
    private RedisCacheMgr redisCacheMgr;
    private Producer kafkaProducer;
    private ObjectMapper objectMapper;
    private UserUtilityService userUtilityService;
    private ContentService contentService;
    private NotificationTriggerService notificationTriggerService;

    public ProgramCoordinatorServiceImpl(ProgramCoordinatorRepository programCoordinatorRepository, ProgramCoordinatorRoleRepository programCoordinatorRoleRepository, AccessTokenValidator accessTokenValidator, RedisCacheMgr redisCacheMgr, Producer kafkaProducer, ObjectMapper objectMapper, UserUtilityService userUtilityService, ContentService contentService, NotificationTriggerService notificationTriggerService) {
        this.programCoordinatorRepository = programCoordinatorRepository;
        this.programCoordinatorRoleRepository = programCoordinatorRoleRepository;
        this.accessTokenValidator = accessTokenValidator;
        this.contentService = contentService;
        this.notificationTriggerService = notificationTriggerService;
        this.redisCacheMgr = redisCacheMgr;
        this.kafkaProducer = kafkaProducer;
        this.objectMapper = objectMapper;
        this.userUtilityService = userUtilityService;
    }

    @PostConstruct
    public void loadRoles() {
        List<ProgramCoordinatorRoleEntity> roles = programCoordinatorRoleRepository.findAll();

        roleMap = roles.stream()
                .collect(Collectors.toMap(
                        ProgramCoordinatorRoleEntity::getId,
                        ProgramCoordinatorRoleEntity::getRoleName));

        roleCodeToIdMap = roles.stream()
                .collect(Collectors.toMap(
                        role -> role.getRoleCode().trim().toLowerCase(Locale.ROOT),
                        ProgramCoordinatorRoleEntity::getId));

        defaultProgramCoordinatorRoleId = roleMap.entrySet()
                .stream()
                .filter(entry -> Constants.PROGRAM_COORDINATOR_KEY.equalsIgnoreCase(entry.getValue()))
                .map(Map.Entry::getKey)
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("Program Coordinator role not found"));
    }

    @Override
    public SBApiResponse upsert(String programId, List<ProgramCoordinatorUpsertRequest> requests, String token) {

        SBApiResponse response = new SBApiResponse(Constants.API_PROGRAM_COORDINATOR_UPSERT);

        try {

            List<String> userRoles = accessTokenValidator.fetchUserRolesFromToken(token);
            boolean hasAccess = userRoles.stream().anyMatch(allowedRoles::contains);

            if (!hasAccess) {
                response.getParams().setErrmsg(
                        ERROR_REQUIRED_ROLE_PREFIX + String.join(", ", allowedRoles));
                response.setResponseCode(HttpStatus.FORBIDDEN);
                return response;
            }

            if (!validateUpsertRequest(requests, response)) {
                return response;
            }

            UUID actorUuid = java.util.UUID.fromString(accessTokenValidator.fetchUserIdFromAccessToken(token));

            List<String> addedOrUpdated = new ArrayList<>();
            List<String> removed = new ArrayList<>();
            Set<String> affectedUsers = new HashSet<>();
            Map<Short, List<String>> roleIdToNewlyAddedUserIds = new HashMap<>();

            for (ProgramCoordinatorUpsertRequest request : requests) {
                affectedUsers.add(request.getUserId().toString());
                applyCoordinatorUpsert(programId, request, actorUuid, addedOrUpdated, removed, roleIdToNewlyAddedUserIds);
            }

            if (CollectionUtils.isNotEmpty(addedOrUpdated) || CollectionUtils.isNotEmpty(removed)) {

                Map<String, Object> event = new HashMap<>();
                event.put(Constants.EVENT_TYPE, Constants.EVENT_TYPE_COORDINATOR_LIST_SYNCED);
                event.put(Constants.USER_IDS, affectedUsers);
                event.put(Constants.TIMESTAMP, Instant.now().toString());

                kafkaProducer.push(coordinatorSyncTopic, event);
            }

            notifyNewlyAddedCoordinators(programId, roleIdToNewlyAddedUserIds, actorUuid, token);

            Map<String, Object> result = new HashMap<>();
            result.put(Constants.PROGRAM_ID, programId);
            result.put(Constants.ADDED_OR_UPDATED, addedOrUpdated);
            result.put(Constants.REMOVED, removed);

            response.put(Constants.RESPONSE, result);
            response.getParams().setStatus(Constants.SUCCESSFUL);
            response.setResponseCode(HttpStatus.OK);

        } catch (Exception ex) {
            logger.error("Error while upserting coordinators", ex);
            response.getParams().setErrmsg(Constants.INTERNAL_SERVER_ERROR);
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }

        return response;

    }

    private void applyCoordinatorUpsert(String programId, ProgramCoordinatorUpsertRequest request, UUID actorUuid,
            List<String> addedOrUpdated, List<String> removed, Map<Short, List<String>> roleIdToNewlyAddedUserIds) {

        if (request.getStatus().equals(Constants.ACTIVE_STATUS_PC)) {

            Boolean isCoTrainer = request.getIsCoTrainer() != null
                    ? request.getIsCoTrainer()
                    : Boolean.FALSE;

            int rows = programCoordinatorRepository.addOrResurrect(
                    programId,
                    request.getUserId(),
                    request.getRoleId(),
                    isCoTrainer,
                    actorUuid);

            if (rows > 0) {
                addedOrUpdated.add(request.getUserId().toString());
                roleIdToNewlyAddedUserIds
                        .computeIfAbsent(request.getRoleId(), key -> new ArrayList<>())
                        .add(request.getUserId().toString());
            }

        } else {

            int rows = programCoordinatorRepository.softRemove(
                    programId,
                    request.getUserId(),
                    actorUuid);

            if (rows > 0) {
                removed.add(request.getUserId().toString());
            }
        }
    }

    @Override
    public SBApiResponse list(String programId, Map<String, Object> requestMap, String token) {
        SBApiResponse response = new SBApiResponse(Constants.API_PROGRAM_COORDINATOR_LIST);
        try {
            Map<String, Object> request = (Map<String, Object>) requestMap.get(REQUEST);

            if(MapUtils.isEmpty(request)) {
                response.getParams().setErrmsg(REQUEST_PAYLOAD_EMPTY);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }

            int limit = request.get(LIMIT) != null
                    ? (Integer) request.get(LIMIT)
                    : defaultLimit;

            int offset = request.get(OFFSET) != null
                    ? (Integer) request.get(OFFSET)
                    : DEFAULT_OFFSET;

            String sortBy = (String) request.get(SORT_BY_KEYWORD);
            String sortDirection = (String) request.get(SORT_DIRECTION);
            List<String> roleNames = (List<String>) request.get(ROLE_NAME);
            List<String> filterUserIds = (List<String>) request.get(Constants.USER_IDS);

            int safeLimit = limit > 0 ? limit : defaultLimit;
            int safeOffset = offset >= 0 ? offset : DEFAULT_OFFSET;
            int page = safeOffset / safeLimit;
            String sortColumn = sortableFields.contains(sortBy) ? sortBy : null;

            Pageable pageable = buildPageable(page, safeLimit, sortColumn, sortDirection);

            List<ProgramCoordinatorListDto> coordinators;
            long totalElements;

            if (CollectionUtils.isNotEmpty(filterUserIds)) {

                List<UUID> filterUserUuids = parseFilterUserIds(filterUserIds, response);
                if (filterUserUuids.isEmpty()) {
                    return response;
                }

                coordinators = programCoordinatorRepository.findCoordinatorsByUserIds(programId, filterUserUuids);
                totalElements = coordinators.size();

            } else {

                Page<ProgramCoordinatorListDto> result;

                if (CollectionUtils.isEmpty(roleNames)) {
                    result = programCoordinatorRepository.findCoordinators(programId, pageable);
                } else {
                    result = programCoordinatorRepository.findCoordinators(programId, roleNames, pageable);
                }

                coordinators = result.getContent();
                totalElements = result.getTotalElements();
            }

            List<String> userIds = coordinators.stream()
                    .map(item -> item.getUserId().toString())
                    .distinct()
                    .collect(Collectors.toList());
            Map<String, SearchUserApiContent> userProfiles = getUserProfiles(userIds, token);
            List<Map<String, Object>> content = new ArrayList<>();

            for (ProgramCoordinatorListDto item : coordinators) {

                Map<String, Object> coordinatorMap = new HashMap<>();

                coordinatorMap.put(Constants.USER_ID, item.getUserId());
                coordinatorMap.put(Constants.ROLE_ID, item.getRoleId());
                coordinatorMap.put(Constants.ROLE_NAME, item.getRoleName());
                coordinatorMap.put(Constants.IS_CO_TRAINER, Boolean.TRUE.equals(item.getIsCoTrainer()));
                coordinatorMap.put(Constants.CREATED_BY, item.getCreatedBy());
                coordinatorMap.put(Constants.CREATED_ON, item.getCreatedOn());
                coordinatorMap.put(Constants.UPDATED_ON, item.getUpdatedOn());

                SearchUserApiContent profile = userProfiles.get(item.getUserId().toString());

                populateCoordinatorProfile(coordinatorMap, profile);

                content.add(coordinatorMap);
            }

            Map<String, Object> responseMap = new HashMap<>();
            responseMap.put(Constants.CONTENT, content);
            responseMap.put(Constants.COUNT, totalElements);
            responseMap.put(Constants.LIMIT, safeLimit);
            responseMap.put(Constants.OFFSET, safeOffset);

            response.put(Constants.RESPONSE, responseMap);

            response.getParams().setStatus(Constants.SUCCESSFUL);
            response.setResponseCode(HttpStatus.OK);
        } catch (Exception ex) {
            String errMsg = PROGRAM_COORDINATOR_LIST_EXCEPTION + ex.getMessage();
            logger.error(errMsg, ex);
            response.getParams().setErrmsg(errMsg);
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
        return response;
    }

    private Pageable buildPageable(int page, int safeLimit, String sortColumn, String sortDirection) {
        if (sortColumn != null) {
            Sort.Direction direction = DESCENDING_ORDER.equalsIgnoreCase(sortDirection) ? Sort.Direction.DESC
                    : Sort.Direction.ASC;
            return PageRequest.of(page, safeLimit, Sort.by(direction, sortColumn));
        }
        return PageRequest.of(page, safeLimit);
    }

    private List<UUID> parseFilterUserIds(List<String> filterUserIds, SBApiResponse response) {
        List<UUID> filterUserUuids = new ArrayList<>();
        for (String filterUserId : filterUserIds) {
            try {
                filterUserUuids.add(java.util.UUID.fromString(filterUserId));
            } catch (IllegalArgumentException ex) {
                response.getParams().setErrmsg(Constants.INVALID_USER_ID + filterUserId);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return Collections.emptyList();
            }
        }
        return filterUserUuids;
    }

    @Override
    public SBApiResponse getProgramCoordinator(String programId, String token) {

        SBApiResponse response = new SBApiResponse(Constants.API_PROGRAM_COORDINATOR_READ);

        try {

            List<ProgramCoordinatorEntity> coordinators = programCoordinatorRepository.findActiveByProgramId(programId);

            if (CollectionUtils.isEmpty(coordinators)) {
                response.getParams().setStatus(Constants.FAILED);
                response.getResult().put(Constants.COORDINATORS, Collections.emptyList());
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }

            List<String> userIds = coordinators.stream()
                    .map(pc -> pc.getUserId().toString())
                    .collect(Collectors.toList());

            Map<String, SearchUserApiContent> userProfiles =
                    getUserProfiles(userIds, token);

            List<Map<String, Object>> coordinatorResponse = new ArrayList<>();

            for (ProgramCoordinatorEntity coordinator : coordinators) {

                Map<String, Object> coordinatorMap = new HashMap<>();

                String userId = coordinator.getUserId().toString();

                coordinatorMap.put(Constants.USER_ID, userId);
                coordinatorMap.put(Constants.ROLE_ID, coordinator.getRoleId());
                coordinatorMap.put(Constants.TRAINER_TYPE, roleMap.get(coordinator.getRoleId()));
                coordinatorMap.put(Constants.IS_CO_TRAINER, Boolean.TRUE.equals(coordinator.getIsCoTrainer()));

                populateCoordinatorProfile(
                        coordinatorMap,
                        userProfiles.get(userId));

                coordinatorResponse.add(coordinatorMap);
            }
            response.getParams().setStatus(Constants.SUCCESSFUL);
            response.setResponseCode(HttpStatus.OK);
            response.getResult().put(Constants.COORDINATORS, coordinatorResponse);

        } catch (Exception e) {
            logger.error("Error while fetching program coordinators", e);
            response.getParams().setStatus(Constants.FAILED);
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
            response.getParams().setErrmsg("Failed to fetch program coordinators.");
        }

        return response;
    }


    @Override
    public SBApiResponse getCoordinatorRoles(String authUserToken) {

        SBApiResponse response = new SBApiResponse(Constants.API_PROGRAM_COORDINATOR_ROLES);

        List<String> userRoles = accessTokenValidator.fetchUserRolesFromToken(authUserToken);

        boolean hasAccess = userRoles.stream().anyMatch(allowedRoles::contains);

        if (!hasAccess) {
            response.getParams().setErrmsg(
                    ERROR_REQUIRED_ROLE_PREFIX + String.join(", ", allowedRoles));
            response.setResponseCode(HttpStatus.FORBIDDEN);
            return response;
        }

        try {

            List<Map<String, Object>> roles = new ArrayList<>();

            roleMap.forEach((roleId, roleName) -> {

                if (Constants.PROGRAM_COORDINATOR_KEY.equalsIgnoreCase(roleName)) {
                    return;
                }

                Map<String, Object> role = new HashMap<>();
                role.put(Constants.ROLE_ID, roleId);
                role.put(Constants.ROLE_NAME, roleName);
                roles.add(role);
            });

            response.getResult().put(Constants.ROLES, roles);
            response.getParams().setStatus(Constants.SUCCESSFUL);
            response.setResponseCode(HttpStatus.OK);

        } catch (Exception e) {

            logger.error("Error while fetching coordinator roles", e);

            response.getParams().setStatus(Constants.FAILED);
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
            response.getParams().setErrmsg("Failed to fetch coordinator roles.");
        }

        return response;
    }

    private boolean validateUpsertRequest(List<ProgramCoordinatorUpsertRequest> requests,
                                          SBApiResponse response) {

        if (CollectionUtils.isEmpty(requests)) {
            response.getParams().setErrmsg(Constants.COORDINATOR_LIST_REQUIRED);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return false;
        }

        Set<UUID> userIds = new HashSet<>();

        for (ProgramCoordinatorUpsertRequest request : requests) {

            if (request.getUserId() == null) {
                response.getParams().setErrmsg(Constants.USER_ID_REQUIRED);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return false;
            }

            if (request.getStatus() == null
                    || (!request.getStatus().equals(Constants.ACTIVE_STATUS_PC)
                    && !request.getStatus().equals(Constants.INACTIVE_STATUS_PC))) {

                response.getParams().setErrmsg(Constants.INVALID_STATUS);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return false;
            }

            if (request.getStatus().equals(Constants.ACTIVE_STATUS_PC)
                    && !resolveRole(request, true, response)) {
                return false;
            }

            if (!userIds.add(request.getUserId())) {
                response.getParams().setErrmsg(
                        Constants.DUPLICATE_COORDINATOR + request.getUserId());
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return false;
            }
        }

        return true;
    }

    /**
     * Resolves roleName to roleId (case-insensitive, trimmed) when roleId isn't supplied
     * directly, mutating the request so the rest of the upsert flow can keep reading
     * getRoleId() unchanged. roleId wins when both are supplied.
     */
    private boolean resolveRole(ProgramCoordinatorUpsertRequest request, boolean roleRequired,
                                SBApiResponse response) {

        if (request.getRoleId() != null) {
            if (!programCoordinatorRoleRepository.existsById(request.getRoleId())) {
                response.getParams().setErrmsg(Constants.INVALID_ROLE_ID + request.getRoleId());
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return false;
            }
            return true;
        }

        if (StringUtils.isBlank(request.getRoleName())) {
            if (roleRequired) {
                response.getParams().setErrmsg(Constants.ROLE_REQUIRED);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return false;
            }
            return true;
        }

        String normalizedRoleName = request.getRoleName().trim().toLowerCase(Locale.ROOT);
        Short roleId = roleCodeToIdMap.get(normalizedRoleName);
        if (roleId == null) {
            response.getParams().setErrmsg(Constants.INVALID_ROLE_NAME + request.getRoleName());
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return false;
        }

        request.setRoleId(roleId);
        return true;
    }

    private void populateCoordinatorProfile(
            Map<String, Object> coordinatorMap,
            SearchUserApiContent profile) {

        if (profile == null || profile.getProfileDetails() == null
                || profile.getProfileDetails().getPersonalDetails() == null) {
            return;
        }

        Map<String, Object> personalDetails =
                profile.getProfileDetails().getPersonalDetails();

        Object firstName = personalDetails.get("firstname");
        if (firstName != null) {
            coordinatorMap.put(Constants.FIRST_NAME, firstName.toString());
        }

        Object primaryEmail = personalDetails.get(Constants.PRIMARY_EMAIL);
        if (primaryEmail != null) {
            coordinatorMap.put(Constants.EMAIL, primaryEmail.toString());
        }
    }

    private Map<String, SearchUserApiContent> getUserProfiles(
            List<String> userIds, String token) throws Exception {

        Map<String, SearchUserApiContent> userProfiles = new HashMap<>();
        List<String> missedUsers = new ArrayList<>();

        for (String userId : userIds) {

            String redisKey = Constants.PC_USER_PROFILE_CACHE_KEY + userId;

            String cachedProfile = redisCacheMgr.getCache(redisKey);

            if (StringUtils.isNotBlank(cachedProfile)) {

                SearchUserApiContent profile =
                        objectMapper.readValue(cachedProfile, SearchUserApiContent.class);

                userProfiles.put(userId, profile);

            } else {
                missedUsers.add(userId);
            }
        }

        if (!missedUsers.isEmpty()) {

            List<String> fields = Arrays.asList(
                    Constants.USER_ID,
                    Constants.FIRST_NAME,
                    "profileDetails");

            Map<String, Object> fetchedUsers =
                    userUtilityService.getUsersDataFromUserIds(
                            missedUsers, fields, token);

            for (Map.Entry<String, Object> entry : fetchedUsers.entrySet()) {

                SearchUserApiContent profile =
                        (SearchUserApiContent) entry.getValue();

                userProfiles.put(entry.getKey(), profile);

                redisCacheMgr.putCache(
                        Constants.PC_USER_PROFILE_CACHE_KEY + entry.getKey(),
                        profile,
                        3600);
            }
        }

        return userProfiles;
    }

    /**
     * Notifies newly added/reactivated coordinators that they've been assigned a role
     * (e.g. NLT/SMT/SLT) on this Blended Program. Grouped by roleId since the notification
     * text/role placeholder differs per role. Any failure here is logged and swallowed so it
     * never affects the upsert API's response.
     */
    private void notifyNewlyAddedCoordinators(String programId, Map<Short, List<String>> roleIdToNewlyAddedUserIds,
            UUID actorUuid, String token) {
        if (MapUtils.isEmpty(roleIdToNewlyAddedUserIds)) {
            return;
        }
        try {
            Map<String, Object> programContent = contentService.readContentFromCache(
                    programId, Collections.singletonList(Constants.NAME));
            String programName = MapUtils.isNotEmpty(programContent)
                    ? (String) programContent.get(Constants.NAME)
                    : null;

            Map<String, SearchUserApiContent> actorProfile = getUserProfiles(
                    Collections.singletonList(actorUuid.toString()), token);
            SearchUserApiContent actor = actorProfile.get(actorUuid.toString());
            String actorName = actor != null ? actor.getFirstName() : null;

            for (Map.Entry<Short, List<String>> entry : roleIdToNewlyAddedUserIds.entrySet()) {
                String roleName = roleMap.get(entry.getKey());
                List<String> userIds = entry.getValue();
                if (StringUtils.isBlank(roleName) || CollectionUtils.isEmpty(userIds)) {
                    continue;
                }

                // roleName/title must go in "placeholders" (not "data") since the
                // notification-wrapper-service only substitutes {placeholders} into the
                // message template - "data" is passed through as opaque payload metadata.
                Map<String, String> placeholders = new HashMap<>();
                placeholders.put(Constants.USER_NAME, actorName);
                placeholders.put(Constants.TITLE, programName);
                placeholders.put(Constants.ROLE_NAME, roleName);

                Map<String, Object> data = new HashMap<>();
                data.put(Constants.PROGRAM_ID, programId);

                Map<String, Object> message = new HashMap<>();
                message.put(Constants.PLACE_HOLDERS, placeholders);
                message.put(Constants.DATA, data);

                notificationTriggerService.sendNotification(Constants.PROGRAM_COORDINATOR_ADDED,
                        Constants.ENGAGEMENT, userIds, message);
            }
        } catch (Exception ex) {
            logger.error("Failed to send program coordinator added notification for programId={}", programId, ex);
        }
    }

    @Override
    public SBApiResponse upsertByAdmin(String programId,
                                       List<ProgramCoordinatorUpsertRequest> requests,
                                       String token) {

        SBApiResponse response = new SBApiResponse(Constants.API_PROGRAM_COORDINATOR_ADMIN_UPSERT);

        try {

            List<String> userRoles = accessTokenValidator.fetchUserRolesFromToken(token);

            boolean hasAccess = userRoles.stream().anyMatch(adminAllowedRoles::contains);

            if (!hasAccess) {
                response.getParams().setErrmsg(
                        ERROR_REQUIRED_ROLE_PREFIX + String.join(", ", adminAllowedRoles));
                response.setResponseCode(HttpStatus.FORBIDDEN);
                return response;
            }

            if (!validateAdminUpsertRequest(requests, response)) {
                return response;
            }

            return processAdminUpsert(programId, requests, token);

        } catch (Exception ex) {
            logger.error("Error while upserting coordinators through admin API", ex);
            response.getParams().setErrmsg(Constants.INTERNAL_SERVER_ERROR);
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
            return response;
        }
    }

    private boolean validateAdminUpsertRequest(List<ProgramCoordinatorUpsertRequest> requests,
                                               SBApiResponse response) {

        if (CollectionUtils.isEmpty(requests)) {
            response.getParams().setErrmsg(Constants.COORDINATOR_LIST_REQUIRED);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return false;
        }

        Set<UUID> userIds = new HashSet<>();

        for (ProgramCoordinatorUpsertRequest request : requests) {

            if (request.getUserId() == null) {
                response.getParams().setErrmsg(Constants.USER_ID_REQUIRED);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return false;
            }

            if (!resolveRole(request, false, response)) {
                return false;
            }

            if (!userIds.add(request.getUserId())) {
                response.getParams().setErrmsg(
                        Constants.DUPLICATE_COORDINATOR + request.getUserId());
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return false;
            }
        }

        return true;
    }

    private SBApiResponse processAdminUpsert(String programId,
                                             List<ProgramCoordinatorUpsertRequest> requests, String token) {

        SBApiResponse response = new SBApiResponse(Constants.API_PROGRAM_COORDINATOR_ADMIN_UPSERT);

        try {

            UUID actorUuid =  java.util.UUID.fromString(accessTokenValidator.fetchUserIdFromAccessToken(token));

            List<String> addedOrUpdated = new ArrayList<>();
            List<String> removed = new ArrayList<>();
            Set<String> affectedUsers = new HashSet<>();
            Map<Short, List<String>> roleIdToNewlyAddedUserIds = new HashMap<>();

            for (ProgramCoordinatorUpsertRequest request : requests) {

                affectedUsers.add(request.getUserId().toString());

                Short status = request.getStatus();
                if (status == null) {
                    status = Constants.ACTIVE_STATUS_PC;
                }

                if (status.equals(Constants.ACTIVE_STATUS_PC)) {

                    Short roleId = request.getRoleId();
                    if (roleId == null) {
                        roleId = defaultProgramCoordinatorRoleId;
                    }

                    Boolean isCoTrainer = request.getIsCoTrainer() != null
                            ? request.getIsCoTrainer()
                            : Boolean.FALSE;

                    int rows = programCoordinatorRepository.addOrResurrect(
                            programId,
                            request.getUserId(),
                            roleId,
                            isCoTrainer,
                            actorUuid);

                    if (rows > 0) {
                        addedOrUpdated.add(request.getUserId().toString());
                        roleIdToNewlyAddedUserIds
                                .computeIfAbsent(roleId, key -> new ArrayList<>())
                                .add(request.getUserId().toString());
                    }

                } else {

                    int rows = programCoordinatorRepository.softRemove(
                            programId,
                            request.getUserId(),
                            actorUuid);

                    if (rows > 0) {
                        removed.add(request.getUserId().toString());
                    }
                }
            }

            if (CollectionUtils.isNotEmpty(addedOrUpdated)
                    || CollectionUtils.isNotEmpty(removed)) {

                Map<String, Object> event = new HashMap<>();
                event.put(Constants.EVENT_TYPE, Constants.EVENT_TYPE_COORDINATOR_LIST_SYNCED);
                event.put(Constants.USER_IDS, affectedUsers);
                event.put(Constants.TIMESTAMP, Instant.now().toString());

                kafkaProducer.push(coordinatorSyncTopic, event);
            }

            notifyNewlyAddedCoordinators(programId, roleIdToNewlyAddedUserIds, actorUuid, token);

            Map<String, Object> result = new HashMap<>();
            result.put(Constants.PROGRAM_ID, programId);
            result.put(Constants.ADDED_OR_UPDATED, addedOrUpdated);
            result.put(Constants.REMOVED, removed);

            response.put(Constants.RESPONSE, result);
            response.getParams().setStatus(Constants.SUCCESSFUL);
            response.setResponseCode(HttpStatus.OK);

        } catch (Exception ex) {
            logger.error("Error while processing admin upsert", ex);
            response.getParams().setErrmsg(Constants.INTERNAL_SERVER_ERROR);
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }

        return response;
    }
}
