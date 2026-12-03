package org.sunbird.insights.controller.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.util.ObjectUtils;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.*;
import org.sunbird.insights.entity.LearnerStatsEntity;
import org.sunbird.insights.repository.LearnerStatsRepository;
import org.sunbird.user.service.UserUtilityService;

import javax.annotation.PostConstruct;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.temporal.TemporalAdjusters;
import java.util.*;

import static org.sunbird.common.util.Constants.*;
@Service
public class InsightsServiceImpl implements InsightsService {

    private static final Logger log = LoggerFactory.getLogger(InsightsServiceImpl.class);
    private static final String NO_RECOMMENDATIONS_COURSES_FOUND = "No recommendations courses found";
    private static final String ORG_ID_IS_MISSING = "OrgId is Missing";
    private final CbExtServerProperties serverProperties;

    private final RedisCacheMgr redisCacheMgr;

    private final CassandraOperation cassandraOperation;

    private final CbExtServerProperties extServerProperties;

    private final UserUtilityService userUtilityService;

    private final AccessTokenValidator accessTokenValidator;

    private final LearnerStatsRepository learnerStatsRepository;

    ObjectMapper mapper = new ObjectMapper();

    private Map<String, List<String>> weekRangeFields;
    private Map<String, String> weekRangeCachePrefix;
    private Map<String, Integer> weekRangeCount;

    public InsightsServiceImpl(CbExtServerProperties serverProperties,
            RedisCacheMgr redisCacheMgr,
            CassandraOperation cassandraOperation,
            CbExtServerProperties extServerProperties,
            UserUtilityService userUtilityService,
            AccessTokenValidator accessTokenValidator,
            LearnerStatsRepository learnerStatsRepository) {
        this.serverProperties = serverProperties;
        this.redisCacheMgr = redisCacheMgr;
        this.cassandraOperation = cassandraOperation;
        this.extServerProperties = extServerProperties;
        this.userUtilityService = userUtilityService;
        this.accessTokenValidator = accessTokenValidator;
        this.learnerStatsRepository = learnerStatsRepository;
    }

    @PostConstruct
    public void init() {
        Map<String, List<String>> map = new HashMap<>();
        extServerProperties.getInsightsWeekRange().forEach((key, value) ->
                map.put(key, Collections.unmodifiableList(Arrays.asList(value.split(","))))
        );
        weekRangeFields = Collections.unmodifiableMap(map);

        weekRangeCachePrefix = Collections.unmodifiableMap(
                new HashMap<>(extServerProperties.getInsightsWeekRangeCachePrefix())
        );

        Map<String, Integer> countMap = new HashMap<>();
        extServerProperties.getInsightsWeekRangeCount().forEach((key, value) ->
                countMap.put(key, Integer.parseInt(value))
        );
        weekRangeCount = Collections.unmodifiableMap(countMap);
    }

    public SBApiResponse insights(Map<String, Object> requestBody, String userId, String weekRange) throws Exception {
        String [] labelsCertificates = {extServerProperties.getInsightsLabelCertificatesAcross(),extServerProperties.getInsightsLabelCertificatesYourDepartment()} ;
        String [] labelsLearningHours = {extServerProperties.getInsightsLabelLearningHoursYourDepartment(),extServerProperties.getInsightsLabelLearningHoursAcross()} ;
        HashMap<String, Object> request = (HashMap<String, Object>) requestBody.get(REQUEST) == null ? new HashMap<>() : (HashMap<String, Object>) requestBody.get(REQUEST);
        HashMap<String, Object> filter = ((HashMap<String, Object>) request.get(FILTERS)) == null ? new HashMap<>() : ((HashMap<String, Object>) request.get(FILTERS));
        ArrayList<String> organizations = (ArrayList<String>) (filter.get(ORGANISATIONS)) ==null ? new ArrayList<>() : (ArrayList<String>) (filter.get(ORGANISATIONS));
        ArrayList<String> keys = nudgeKeys(organizations);
        String[] fieldsArray = keys.toArray(new String[keys.size()]);
        ArrayList<String> certificateOrgs= new ArrayList<>();
        certificateOrgs.add("across");
        ArrayList<String> certificate_keys = nudgeKeys(certificateOrgs);
        String[] fieldsArray_certificates = certificate_keys.toArray(new String[certificate_keys.size()]);
        ArrayList<Object> nudges = new ArrayList<>();
        List<String> lhpLearningHours =  redisCacheMgr.hget(INSIGHTS_LEARNING_HOURS_REDIS_KEY, serverProperties.getRedisInsightIndex(),fieldsArray);
        List<String> lhpCertifications = redisCacheMgr.hget(INSIGHTS_CERTIFICATIONS_REDIS_KEY, serverProperties.getRedisInsightIndex(),fieldsArray_certificates);
        if(lhpLearningHours == null)
            lhpLearningHours = new ArrayList<>();
        if(lhpCertifications ==null)
            lhpCertifications = new ArrayList<>();
        populateIfNudgeExist(lhpLearningHours, nudges, INSIGHTS_TYPE_LEARNING_HOURS,organizations,labelsLearningHours);
        populateIfNudgeExist(lhpCertifications, nudges, INSIGHTS_TYPE_CERTIFICATE,Arrays.asList(fieldsArray_certificates),labelsCertificates);
        HashMap<String, Object> responseMap = new HashMap<>();
        List<String> weekFields = weekRangeFields.getOrDefault(weekRange, weekRangeFields.get(Constants.W4));
        String cachePrefix = weekRangeCachePrefix.getOrDefault(weekRange, Constants.USER_INSIGHTS_CACHE_KEY_PREFIX);
        int weekCount = weekRangeCount.getOrDefault(weekRange, Constants.WEEK_RANGE_COUNT);
        responseMap.put(WEEKLY_CLAPS, populateIfClapsExist(userId, weekFields, cachePrefix, weekCount));
        responseMap.put(NUDGES, nudges);
        SBApiResponse response;
        if (Constants.W12.equals(weekRange)) {
            response = ProjectUtil.createDefaultResponse(API_CHATBOT_INSIGHTS);
        }else {
            response = ProjectUtil.createDefaultResponse(API_USER_INSIGHTS);
        }
        response.getResult().put(RESPONSE, responseMap);
        return response;
    }
    private ArrayList<String> nudgeKeys(ArrayList<String> organizations ){
        ArrayList<String> keys = new ArrayList<>();
        for (String org : organizations) {
            keys.add(org + COLON + YESTERDAY);
            keys.add(org + COLON + TODAY);
        }
        return  keys;
    }
    private Map<String, Object> populateIfClapsExist(String userId, List<String> weekFields, String cacheKeyPrefix, int weekCount) {
        Optional<Map<String, Object>> cachedOpt = getClapsFromUserInsightsRedis(userId, cacheKeyPrefix);

        if (cachedOpt.isPresent()) {
            log.info("successfully fetching data from redis for weekly cap Insights");
            Map<String, Object> cached = cachedOpt.get();
            LocalDate[] dates = populateDate(weekCount);
            cached.put(Constants.START_DATE, dates[0]);
            cached.put(Constants.END_DATE, dates[1]);
            return cached;
        }
        Optional<LearnerStatsEntity> optionalStats = learnerStatsRepository.findById(userId);
        log.info("successfully fetching data from postgres db for weekly cap Insights");
        Map<String, Object> response = new HashMap<>();
        if (optionalStats.isPresent()) {
            LearnerStatsEntity stats = optionalStats.get();
            response.put(USER_ID, stats.getUserId());
            response.put(Constants.TOTAL_CLAPS, stats.getTotalClaps());
            Map<String, String> rawWeekData = new HashMap<>();
            rawWeekData.put(W0, stats.getW0());
            rawWeekData.put(W1, stats.getW1());
            rawWeekData.put(W2, stats.getW2());
            rawWeekData.put(W3, stats.getW3());
            rawWeekData.put(W4, stats.getW4());
            rawWeekData.put(WN1, stats.getWn1());
            rawWeekData.put(WN2, stats.getWn2());
            rawWeekData.put(WN3, stats.getWn3());
            rawWeekData.put(WN4, stats.getWn4());
            rawWeekData.put(WN5, stats.getWn5());
            rawWeekData.put(WN6, stats.getWn6());
            rawWeekData.put(WN7, stats.getWn7());
            for (String field : weekFields) {
                response.put(field, parseWeekField(rawWeekData.get(field)));
            }
        }
        redisCacheMgr.putCacheToUserInsightsRedis(cacheKeyPrefix + userId, response, serverProperties.getRedisUserInsightsTtl(), serverProperties.getRedisUserInsightsIndex());
        LocalDate[] dates = populateDate(weekCount);
        response.put(Constants.START_DATE, dates[0]);
        response.put(Constants.END_DATE, dates[1]);
        return response;
    }
    public void populateIfNudgeExist(List<String> data, ArrayList<Object> nudges, String type, List<String> organizations,String labels[]) {
        for (int i = 0, j = 0; i < data.size(); i += 2, j++) {
            double yesterday = StringUtils.isNotBlank(data.get(i)) ? Double.parseDouble(data.get(i)) : 0.0;
            double today = StringUtils.isNotBlank(data.get(i+1)) ? Double.parseDouble(data.get(i+1)) : 0.0;
            double change;
            if (yesterday != 0.0 || today != 0.0) {
                if (yesterday != 0.0) {
                    change = ((today - yesterday) / Math.abs(yesterday)) * 100;
                } else {
                    change = 100.0;
                }
            } else {
                change = 0.0;
            }
            HashMap<String, Object> nudge = new HashMap<>();
            nudge.put(PROGRESS, roundToTwoDecimals(change));
            nudge.put(GROWTH, change > 0 ? POSITIVE : NEGATIVE);

            if(organizations.size() > j) {
                String replacer = "";
                if(type.equals(INSIGHTS_TYPE_CERTIFICATE))
                    replacer = String.valueOf ((int)Math.round(today));
                else
                    replacer =  String.valueOf (roundToTwoDecimals(today));

                nudge.put(LABEL, organizations.get(j).equals("across") ? labels[1].replace("{0}",replacer) : labels[0].replace("{0}", replacer));
                nudge.put(ORG, organizations.get(j));
            }
            nudge.put(TYPE, type);
            nudges.add(nudge);
        }
    }

    public LocalDate[] populateDate(int weekCount){
        LocalDate currentDate = LocalDate.now();
        LocalDate endDate = currentDate.with(TemporalAdjusters.next(DayOfWeek.SUNDAY));
        LocalDate startDate = endDate.minusWeeks(weekCount).plusDays(1);
        LocalDate[] local = new LocalDate[2];
        local[0] = startDate;
        local[1] = endDate;
        return local;
    }

    public static double roundToTwoDecimals(double value) {
        return BigDecimal.valueOf(value).setScale(2, RoundingMode.HALF_UP).doubleValue();
    }

    public SBApiResponse readInsightsForOrganisation(Map<String, Object> requestBody, String userId) {
        SBApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_MICRO_SITE_INSIGHTS);
        try {
            Map<String, Object> request = (Map<String, Object>) requestBody.get(REQUEST);
            if (MapUtils.isEmpty(request)) {
                response.getParams().setStatus(Constants.FAILED);
                response.put(MESSAGE, "Request is Missing");
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }
            Map<String, Object> filter = ((Map<String, Object>) request.get(FILTERS));
            if (MapUtils.isEmpty(filter)) {
                response.getParams().setStatus(Constants.FAILED);
                response.put(MESSAGE, "Filter is Missing");
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }
            List<String> organizations = (ArrayList<String>) (filter.get(ORGANISATIONS));
            if (CollectionUtils.isEmpty(organizations)) {
                response.getParams().setStatus(Constants.FAILED);
                response.put(MESSAGE, "Organization is Required");
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }
            Map<String, String> insightKeyMapping = serverProperties.getInsightsMappingKey();
            String valueForInsightKey = insightKeyMapping.getOrDefault(filter.get(Constants.REQUEST_TYPE), Constants.ORGANISATION);
            Map<String, Object> responseMap = new HashMap<>();
            String organisationInsideFieldsProperty =  PropertiesCache.getInstance().getProperty(valueForInsightKey + Constants.INSIGHT_FIELD_KEY);
            String redisKeyForInsightsProperty =  PropertiesCache.getInstance().getProperty(valueForInsightKey + Constants.INSIGHT_REDIS_KEY_MAPPING);
            String cssPropertiesForInsightsProperty =  PropertiesCache.getInstance().getProperty(valueForInsightKey + Constants.INSIGHT_PROPERTY_FIELDS);
            if (StringUtils.isBlank(organisationInsideFieldsProperty) || StringUtils.isBlank(redisKeyForInsightsProperty)) {
                response.getParams().setStatus(Constants.FAILED);
                response.put(MESSAGE, "Not able to find value for requestType.");
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }
            Map<String, String> organisationInsideFields = mapper.readValue(organisationInsideFieldsProperty, new TypeReference<LinkedHashMap<String, Object>>() {
            });
            Map<String, String> redisKeyForInsight =  mapper.readValue(redisKeyForInsightsProperty, new TypeReference<LinkedHashMap<String, Object>>() {
            });
            Map<String, String> cssPropertiesForInsight = mapper.readValue(cssPropertiesForInsightsProperty, new TypeReference<LinkedHashMap<String, Object>>() {
            });
            List<Map<String, Object>> organisationDataMapList = new ArrayList<>();
            for (String organisationId: organizations) {
                Map<String, Object> organisationMap = new HashMap<>();
                List<Map<String, Object>> nudgesDataList = new ArrayList<>();
                for (Map.Entry<String,String> insightFields: organisationInsideFields.entrySet()) {
                    Map<String, Object> nudgesData = new HashMap<>();
                    nudgesData.put(Constants.ICON, insightFields.getValue());
                    populateNudgeForMicroSite(insightFields.getKey(), organisationId, cssPropertiesForInsight,
                            redisKeyForInsight.get(insightFields.getKey()), nudgesData);
                    nudgesDataList.add(nudgesData);
                }
                organisationMap.put(Constants.ORG_ID, organisationId);
                organisationMap.put(Constants.DATA, nudgesDataList);
                organisationDataMapList.add(organisationMap);
            }
            responseMap.put(NUDGES, organisationDataMapList);
            response.getResult().put(RESPONSE, responseMap);
        } catch (Exception e) {
            log.error("Failed to get Insight Info for OrgId", e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErrmsg(e.getMessage());
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
        return response;
    }

    public void populateNudgeForMicroSite(String label, String organisationId, Map<String, String> additionalCssFields, String redisKey, Map<String, Object> nudgesData) {
       List<String> redisData = redisCacheMgr.hget(redisKey, serverProperties.getRedisInsightIndex(), organisationId);
       if (CollectionUtils.isNotEmpty(redisData)) {
           nudgesData.put(Constants.LABEL, label);
           nudgesData.put(Constants.VALUE, redisData.get(0));
           nudgesData.putAll(additionalCssFields);
       } else {
           log.error("Not able to fetch Data from redis key for key: {} for organisation: {}", redisKey, organisationId);
       }
    }

    @Override
    public SBApiResponse fetchNationalLearningData() {
        SBApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_NATIONAL_LEARNING_WEEK_INSIGHTS);
        try {
            String redisKeyMappingStr = serverProperties.getNationalLearningInsightsRedisKeyMapping();
            String fieldIconsStr = serverProperties.getNationalLearningInsightsFields();
            String uiPropertiesStr = serverProperties.getNationalLearningInsightsPropertyFields();

            ObjectMapper objectMapper = new ObjectMapper();
            Map<String, String> redisKeyMapping = objectMapper.readValue(redisKeyMappingStr, new TypeReference<Map<String, String>>() {
            });
            Map<String, String> fieldIcons = objectMapper.readValue(fieldIconsStr, new TypeReference<Map<String, String>>() {
            });
            Map<String, Object> uiProperties = objectMapper.readValue(uiPropertiesStr, new TypeReference<Map<String, Object>>() {
            });

            List<Map<String, Object>> insightsList = new ArrayList<>();
            for (Map.Entry<String, String> entry : redisKeyMapping.entrySet()) {
                String insightLabel = entry.getKey();
                String redisKey = entry.getValue();
                String redisData = redisCacheMgr.getCacheFromDataRedish(redisKey, serverProperties.getRedisInsightIndex());
                Map<String, Object> insightData = new HashMap<>();
                String iconUrl = fieldIcons.get(insightLabel);
                insightData.put(ICON, iconUrl);
                insightData.put(LABEL, insightLabel);
                insightData.put(VALUE, redisData);
                insightData.putAll(uiProperties);
                insightsList.add(insightData);
            }
            response.getResult().put(DATA, insightsList);
            response.getParams().setStatus(Constants.SUCCESS);
            response.setResponseCode(HttpStatus.OK);
            log.info("successfully fetching data from redis for National Learning week Insights");
        } catch (Exception e) {
            log.error("Error while fetching National Learning Week Insights", e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErrmsg(e.getMessage());
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
        return response;
    }

    @Override
    public SBApiResponse getCourseRecommendationsByDesignation(String authToken) {
        SBApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_COURSE_RECOMMENDATIONS);
        String orgId = null;
        String designation = null;
        try {
            String userId = fetchUserIdFromToken(authToken, response);
            if (userId == null) return response;
            Map<String, Object> userData = userUtilityService.getUsersReadData(userId, null, null);

            if (CollectionUtils.isNotEmpty(Collections.singleton(userData))) {
                designation = extractDesignation(userData,response);
                if (StringUtils.isEmpty(designation)) {
                    log.warn("Designation is missing for user with ID: {}", userId);
                    return response;
                }
                designation = designation.toUpperCase();
                orgId = (String) userData.get(Constants.ROOT_ORG_ID);
            }
            String errMsg = validateUserInfo(orgId, response, designation);
            if (StringUtils.isNotEmpty(errMsg)) return response;

            String subKey = orgId + "_" + designation;
            String redisKey = serverProperties.getCourseRecommendationsByDesignationKey();
            List<String> redisData = redisCacheMgr.hget(redisKey, serverProperties.getRedisInsightIndex(), subKey);
            if (CollectionUtils.isEmpty(redisData) || StringUtils.isBlank(redisData.get(0))) {
                log.info("No recommendations courses found with this subKey{}",subKey);
                response.getParams().setStatus(Constants.FAILED);
                response.put(Constants.MESSAGE, NO_RECOMMENDATIONS_COURSES_FOUND);
                response.setResponseCode(HttpStatus.OK);
                return response;
            }
            String recommendationsString = redisData.get(0);
            List<String> recommendations = Arrays.asList(recommendationsString.split(","));
            response.getParams().setStatus(Constants.SUCCESS);
            response.put(Constants.COURSE_LIST, recommendations);
            response.setResponseCode(HttpStatus.OK);
        } catch (Exception e) {
            log.error("Error while fetching recommendation course", e);
            response.getParams().setStatus(Constants.FAILED);
            response.put(Constants.MESSAGE, "Internal Server Error");
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
        return response;
    }

    @Override
    public SBApiResponse fetchStateLearningData(Map<String,Object> request) {
        SBApiResponse response = ProjectUtil.createDefaultResponse(API_STATE_LEARNING_WEEK_INSIGHTS);
        Map<String, Object> requestData = (Map<String, Object>) request.get(Constants.REQUEST);
        String orgId = (String) requestData.get(MDOID);
        try {
            String redisKeyMappingStr = serverProperties.getStateLearningInsightsRedisKeyMapping();
            String fieldIconsStr = serverProperties.getNationalLearningInsightsFields();
            String uiPropertiesStr = serverProperties.getNationalLearningInsightsPropertyFields();

            ObjectMapper objectMapper = new ObjectMapper();
            Map<String, String> redisKeyMapping = objectMapper.readValue(redisKeyMappingStr, new TypeReference<Map<String, String>>() {
            });
            Map<String, String> fieldIcons = objectMapper.readValue(fieldIconsStr, new TypeReference<Map<String, String>>() {
            });
            Map<String, Object> uiProperties = objectMapper.readValue(uiPropertiesStr, new TypeReference<Map<String, Object>>() {
            });

            List<Map<String, Object>> insightsList = new ArrayList<>();
            for (Map.Entry<String, String> entry : redisKeyMapping.entrySet()) {
                String insightLabel = entry.getKey();
                String redisKey = entry.getValue();
                String redisData;
                redisData = redisCacheMgr.getHashedCacheFromDataRedis(redisKey, serverProperties.getRedisInsightIndex(), orgId);
                Map<String, Object> insightData = new HashMap<>();
                String iconUrl = fieldIcons.get(insightLabel);
                insightData.put(ICON, iconUrl);
                insightData.put(LABEL, insightLabel);
                insightData.put(VALUE, redisData);
                insightData.putAll(uiProperties);
                insightsList.add(insightData);
            }
            response.getResult().put(DATA, insightsList);
            log.info("successfully fetching data from redis for State Learning week Insights of org : "+orgId);
        } catch (Exception e) {
            log.error("Error while fetching State Learning Week Insights of org : {}", orgId, e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErrmsg(e.getMessage());
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
        return response;
    }

    private String validateUserInfo(String orgId, SBApiResponse response, String designation) {
        if (StringUtils.isEmpty(orgId)) {
            response.getParams().setStatus(Constants.FAILED);
            response.put(Constants.MESSAGE, ORG_ID_IS_MISSING);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return ORG_ID_IS_MISSING;
        }
        if (StringUtils.isEmpty(designation)) {
            response.getParams().setStatus(Constants.FAILED);
            response.put(Constants.MESSAGE, "Designation is Missing");
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return "Designation is Missing";
        }
        return null;
    }

    private String extractDesignation(Map<String, Object> userData, SBApiResponse response) {
        ObjectMapper objectMapper = new ObjectMapper();
        JsonNode userDataNode = objectMapper.convertValue(userData, JsonNode.class);
        JsonNode profileDetails = userDataNode.get(Constants.PROFILE_DETAILS);
        if (profileDetails == null) {
            log.warn("User profile details are missing in the provided user data.");
            response.getParams().setStatus(FAILED);
            response.put(MESSAGE, "User profile details are missing.");
            response.setResponseCode(HttpStatus.OK);
            return null;
        }
        JsonNode professionalDetailsArray = profileDetails.get("professionalDetails");
        if (professionalDetailsArray == null || professionalDetailsArray.size() == 0) {
            log.warn("Professional details are missing or not an array in the user profile.");
            response.getParams().setStatus(FAILED);
            response.put(MESSAGE, "User professional details are not available");
            response.setResponseCode(HttpStatus.OK);
            return null;
        }
        JsonNode professionalDetails = professionalDetailsArray.get(0);
      
        if (professionalDetails == null) {
            log.warn("Professional details are missing in the user profile.");
            response.getParams().setStatus(FAILED);
            response.put(MESSAGE, "Professional details entry is unavailable for the user");
            response.setResponseCode(HttpStatus.OK);
            return null;
        }
        JsonNode designationNode = professionalDetails.get(DESIGNATION);
        if(designationNode == null ||CollectionUtils.isEmpty(Collections.singleton(designationNode))) {
            response.getParams().setStatus(FAILED);
            response.put(MESSAGE, "Designation is unavailable for the user");
            response.setResponseCode(HttpStatus.OK);
            log.warn("Designation is missing in professional details.");
            return null;
        }
        return designationNode.asText();
    }


    private String fetchUserIdFromToken(String authUserToken, SBApiResponse response) {
        String userId = accessTokenValidator.fetchUserIdFromAccessToken(authUserToken);
        if (ObjectUtils.isEmpty(userId)) {
            updateErrorDetails(response, HttpStatus.BAD_REQUEST);
        }
        return userId;
    }

    private void updateErrorDetails(SBApiResponse response, HttpStatus responseCode) {
        response.getParams().setStatus(Constants.FAILED);
        response.getParams().setErrmsg(Constants.USER_ID_DOESNT_EXIST);
        response.setResponseCode(responseCode);
    }

    @Override
    public SBApiResponse getCourseRecommendationsByDesignationV2(String authToken) {
        SBApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_COURSE_RECOMMENDATIONS);
        String orgId = null;
        try {
            String userId = fetchUserIdFromToken(authToken, response);
            if (userId == null) return response;
            Map<String, Object> userData = userUtilityService.getUsersReadData(userId, null, null);

            if (CollectionUtils.isNotEmpty(Collections.singleton(userData))) {
                orgId = (String) userData.get(Constants.ROOT_ORG_ID);
            }
            String errMsg = validateUserInfoV2(orgId, response);
            if (StringUtils.isNotEmpty(errMsg)) return response;

            String subKey = orgId;
            String redisKey = serverProperties.getCourseRecommendationsByDesignationKey();
            List<String> redisData = redisCacheMgr.hget(redisKey, serverProperties.getRedisInsightIndex(), subKey);
            if (CollectionUtils.isEmpty(redisData) || StringUtils.isBlank(redisData.get(0))) {
                log.info("No recommendations courses found with this subKey{}",subKey);
                response.getParams().setStatus(Constants.FAILED);
                response.put(Constants.MESSAGE, NO_RECOMMENDATIONS_COURSES_FOUND);
                response.setResponseCode(HttpStatus.OK);
                return response;
            }
            String recommendationsString = redisData.get(0);
            if (CollectionUtils.isEmpty(Collections.singleton(recommendationsString))) {
                log.info("No recommendations courses found with this orgId{}",subKey);
                response.getParams().setStatus(Constants.FAILED);
                response.put(Constants.MESSAGE, NO_RECOMMENDATIONS_COURSES_FOUND);
                response.setResponseCode(HttpStatus.OK);
                return response;
            }
            List<String> recommendations = Arrays.asList(recommendationsString.split(","));
            response.getParams().setStatus(Constants.SUCCESS);
            response.put(Constants.COURSE_LIST, recommendations);
            response.setResponseCode(HttpStatus.OK);
        } catch (Exception e) {
            log.error("Error while fetching recommendation course", e);
            response.getParams().setStatus(Constants.FAILED);
            response.put(Constants.MESSAGE, "Internal Server Error");
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
        return response;
    }

    private String validateUserInfoV2(String orgId, SBApiResponse response) {
        if (StringUtils.isEmpty(orgId)) {
            response.getParams().setStatus(Constants.FAILED);
            response.put(Constants.MESSAGE, ORG_ID_IS_MISSING);
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return ORG_ID_IS_MISSING;
        }
        return null;
    }

    public SBApiResponse landingPageMatrix() {
        SBApiResponse response = ProjectUtil.createDefaultResponse(Constants.READ_REPORT_ACCESS_API);
        Map<String, Object> result = new HashMap<>();
        try {
            Map<String, String> landingPageInsightsRedisKeyMap = mapper.readValue(serverProperties.getLandingPageInsightsRedisKeyMapping(), new TypeReference<Map<String, String>>() {
            });

            landingPageInsightsRedisKeyMap.forEach((label, redisKey) -> {
                try {
                    Object cacheValue = redisCacheMgr.getCacheFromDataRedish(redisKey, serverProperties.getRedisInsightIndex());
                    if (cacheValue == null) {
                        log.warn("Redis cache miss for key: {}", redisKey);
                    }
                    result.put(label, cacheValue);
                } catch (Exception e) {
                    log.error("Error fetching Redis data for key: {}", redisKey, e);
                    result.put(label, null);
                }
            });

        } catch (IOException e) {
            log.error("Error fetching landing page insights data", e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErrmsg("Internal server error");
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
        response.getResult().put(DATA, result);
        return response;
    }

    /**
     * Attempts to fetch the user's weekly claps/stats from the dedicated UserInsights Redis cache.
     *
     * <p>The cached payload contains {@code userId}, {@code totalClaps}, and weekly breakdown fields
     * ({@code W1}–{@code W4}) but intentionally excludes date fields, as those are always derived
     * fresh from the current date to remain accurate across the TTL window.</p>
     *
     * <p>Returns an empty map on cache miss or any Redis connectivity failure, allowing the caller
     * to fall back gracefully to the Postgres read path.</p>
     *
     * @param userId the authenticated user's ID used to construct the Redis cache key
     * @return an {@link Optional} containing the cached clap stats map on hit, or empty on miss/error
     */
    private Optional<Map<String, Object>> getClapsFromUserInsightsRedis(String userId, String cacheKeyPrefix) {
        try {
            String cachedData = redisCacheMgr.getCacheFromUserInsightsRedis(cacheKeyPrefix + userId, serverProperties.getRedisUserInsightsIndex());
            if (StringUtils.isNotBlank(cachedData)) {
                Map<String, Object> cached = mapper.readValue(cachedData, new TypeReference<Map<String, Object>>() {
                });
                log.debug("UserInsights Redis cache hit for userId: {}", userId);
                return Optional.of(cached);
            }
        } catch (Exception e) {
            log.warn("UserInsights Redis cache unavailable for userId: {}, falling back to Postgres", userId, e);
        }
        return Optional.empty();
    }

    private Object parseWeekField(Object raw) {
        if (raw instanceof String) {
            try {
                return mapper.readTree((String) raw);
            } catch (Exception e) {
                log.error("Failed to parse week field as JSON", e);
            }
        }
        return raw;
    }
}

