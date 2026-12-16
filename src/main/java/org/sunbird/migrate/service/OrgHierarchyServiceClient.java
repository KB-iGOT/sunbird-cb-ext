package org.sunbird.migrate.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.util.UriComponentsBuilder;
import org.sunbird.cache.RedisCacheMgr;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.migrate.exception.OrgHierarchyServiceException;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

@Service
public class OrgHierarchyServiceClient {

    private final Logger log = LoggerFactory.getLogger(getClass().getName());

    private final OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    private final CbExtServerProperties serverConfig;
    private final RedisCacheMgr redisCacheMgr;
    private final ObjectMapper mapper;

    public OrgHierarchyServiceClient(OutboundRequestHandlerServiceImpl outboundRequestHandlerService,
            CbExtServerProperties serverConfig, RedisCacheMgr redisCacheMgr, ObjectMapper mapper) {
        this.outboundRequestHandlerService = outboundRequestHandlerService;
        this.serverConfig = serverConfig;
        this.redisCacheMgr = redisCacheMgr;
        this.mapper = mapper;
    }

    public List<Map<String, String>> fetchMasterData(String orgId, String accessToken) {
        String cacheKey = Constants.MASTER_ORG_HIERARCHY_DATA_CACHE_KEY_PREFIX + orgId;
        Map<String, Object> result = readCachedCompleteResult(cacheKey, orgId);

        if (result.isEmpty()) {
            Map<String, Object> response = callCompleteApi(orgId, accessToken);
            if (MapUtils.isEmpty(response) || !Constants.OK.equals(response.get(Constants.RESPONSE_CODE))) {
                log.error("cb-org-hierarchy-service /complete call failed for orgId: {}. Response: {}", orgId, response);
                return Collections.emptyList();
            }
            result = (Map<String, Object>) response.get(Constants.RESULT);
        }

        List<Map<String, String>> masterData = new ArrayList<>();
        flattenOrgTree(result, null, masterData);

        if (masterData.isEmpty()) {
            log.warn("cb-org-hierarchy-service : hierarchy complete API returned a successful response with no org records for orgId: {}", orgId);
        }
        return masterData;
    }

    public List<Map<String, String>> filterSubtree(List<Map<String, String>> masterData, String orgId) {
        if (CollectionUtils.isEmpty(masterData) || StringUtils.isEmpty(orgId)) {
            return Collections.emptyList();
        }
        boolean orgPresent = masterData.stream().anyMatch(entry -> orgId.equals(entry.get(Constants.ID)));
        if (!orgPresent) {
            return Collections.emptyList();
        }
        Map<String, List<String>> childIdsByParentId = masterData.stream()
                .collect(Collectors.groupingBy(entry -> String.valueOf(entry.get(Constants.PARENT_ID)),
                        Collectors.mapping(entry -> entry.get(Constants.ID), Collectors.toList())));

        Set<String> subtreeIds = collectDescendantIds(orgId, childIdsByParentId);
        return masterData.stream().filter(entry -> subtreeIds.contains(entry.get(Constants.ID)))
                .collect(Collectors.toList());
    }

    private Set<String> collectDescendantIds(String rootId, Map<String, List<String>> childIdsByParentId) {
        Set<String> visited = new HashSet<>();
        Deque<String> pending = new ArrayDeque<>();
        pending.add(rootId);
        while (!pending.isEmpty()) {
            String currentId = pending.poll();
            if (visited.add(currentId)) {
                pending.addAll(childIdsByParentId.getOrDefault(currentId, Collections.emptyList()));
            }
        }
        return visited;
    }

    private Map<String, Object> readCachedCompleteResult(String cacheKey, String orgId) {
        String cachedDataStr = redisCacheMgr.getCache(cacheKey);

        if (StringUtils.isEmpty(cachedDataStr) || Constants.NULL_STRING.equalsIgnoreCase(cachedDataStr)
                || Constants.EMPTY_JSON_OBJECT.equals(cachedDataStr)) {
            return Collections.emptyMap();
        }

        log.debug("Cache hit for fetchMasterData, orgId: {}", orgId);
        try {
            return mapper.readValue(cachedDataStr, new TypeReference<Map<String, Object>>() {});
        } catch (IOException e) {
            throw new OrgHierarchyServiceException("Failed to parse cached org hierarchy data for orgId: " + orgId, e);
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> callCompleteApi(String orgId, String accessToken) {
        String url = UriComponentsBuilder
                .fromHttpUrl(serverConfig.getOrgHierarchyServiceUrl() + serverConfig.getOrgHierarchyServiceCompletePath()
                        + "/" + orgId + "/" + Constants.COMPLETE)
                .queryParam(Constants.LEVEL_REQUIRED, Constants.FALSE)
                .toUriString();
        Map<String, String> headers = new HashMap<>();
        headers.put(Constants.X_AUTH_TOKEN, accessToken);
        return (Map<String, Object>) outboundRequestHandlerService.fetchUsingGetWithHeaders(url, headers);
    }

    @SuppressWarnings("unchecked")
    private void flattenOrgTree(Map<String, Object> node, String parentId, List<Map<String, String>> collector) {
        if (MapUtils.isEmpty(node)) {
            return;
        }
        String id = (String) node.get(Constants.ID);
        if (StringUtils.isNotEmpty(id)) {
            Map<String, String> entry = new HashMap<>();
            entry.put(Constants.ID, id);
            entry.put(Constants.CHANNEL, (String) node.get(Constants.NAME));
            entry.put(Constants.PARENT_ID, parentId);
            collector.add(entry);
        }

        List<Map<String, Object>> children = (List<Map<String, Object>>) node.get(Constants.ASSOCIATIONS);
        if (CollectionUtils.isNotEmpty(children)) {
            for (Map<String, Object> child : children) {
                flattenOrgTree(child, id, collector);
            }
        }
    }
}
