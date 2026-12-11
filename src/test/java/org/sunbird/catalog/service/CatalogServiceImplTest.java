package org.sunbird.catalog.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestTemplate;
import org.sunbird.catalog.model.Catalog;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

class CatalogServiceImplTest {

    @Mock
    private RestTemplate restTemplate;

    @Mock
    private CbExtServerProperties extServerProperties;

    @Mock
    private OutboundRequestHandlerServiceImpl outboundRequestHandlerServiceImpl;

    private CatalogServiceImpl service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new CatalogServiceImpl(restTemplate, extServerProperties, outboundRequestHandlerServiceImpl);

        when(extServerProperties.getSbApiKey()).thenReturn("apiKey");
        when(extServerProperties.getKmBaseHost()).thenReturn("http://host");
        when(extServerProperties.getKmFrameWorkPath()).thenReturn("/framework/");
        when(extServerProperties.getTaxonomyFrameWorkName()).thenReturn("taxonomy");
        when(extServerProperties.getTaxonomyCategoryName()).thenReturn("sector");
        when(extServerProperties.getKmFrameworkTermSearchPath()).thenReturn("/term/search");
        when(extServerProperties.getKmFrameworkTermReadPath()).thenReturn("/term/read");
        when(extServerProperties.getKmFrameworkTermCreatePath()).thenReturn("/term/create");
        when(extServerProperties.getSectorFrameworkName()).thenReturn("sectorFwk");
        when(extServerProperties.getSectorCategoryName()).thenReturn("sectorCat");
        when(extServerProperties.getSectorFields()).thenReturn(Arrays.asList(Constants.NAME, Constants.IDENTIFIER, Constants.IMG_URL_KEY));
        when(extServerProperties.getSubSectorFields()).thenReturn(Arrays.asList(Constants.NAME, Constants.IDENTIFIER));
    }

    // ---------------- getCatalog ----------------

    @Test
    void getCatalog_success() {
        String json = "{\"params\":{\"status\":\"successful\"},\"result\":{\"framework\":{\"categories\":[{\"identifier\":\"id1\",\"name\":\"sector\",\"terms\":[{\"name\":\"t1\"}]}]}}}";
        ResponseEntity<String> respEntity = new ResponseEntity<>(json, HttpStatus.OK);
        when(restTemplate.exchange(anyString(), eq(org.springframework.http.HttpMethod.GET), any(), eq(String.class)))
                .thenReturn(respEntity);

        Catalog catalog = service.getCatalog("token", true);
        assertNotNull(catalog);
        assertNotNull(catalog.getTerms());
        assertEquals(1, catalog.getTerms().size());
    }

    @Test
    void getCatalog_statusNotSuccessful_returnsEmptyCatalog() {
        String json = "{\"params\":{\"status\":\"failed\"},\"result\":{\"framework\":{\"categories\":[]}}}";
        ResponseEntity<String> respEntity = new ResponseEntity<>(json, HttpStatus.OK);
        when(restTemplate.exchange(anyString(), eq(org.springframework.http.HttpMethod.GET), any(), eq(String.class)))
                .thenReturn(respEntity);

        Catalog catalog = service.getCatalog("token", false);
        assertNotNull(catalog);
    }

    @Test
    void getCatalog_exceptionOnParse_returnsEmptyCatalog() {
        ResponseEntity<String> respEntity = new ResponseEntity<>("not-json", HttpStatus.OK);
        when(restTemplate.exchange(anyString(), eq(org.springframework.http.HttpMethod.GET), any(), eq(String.class)))
                .thenReturn(respEntity);

        Catalog catalog = service.getCatalog("token", false);
        assertNotNull(catalog);
        assertNull(catalog.getTerms());
    }

    @Test
    void getCatalog_categoryNameMismatch_noTermsSet() {
        String json = "{\"params\":{\"status\":\"successful\"},\"result\":{\"framework\":{\"categories\":[{\"identifier\":\"id1\",\"name\":\"other\",\"terms\":[{\"name\":\"t1\"}]}]}}}";
        ResponseEntity<String> respEntity = new ResponseEntity<>(json, HttpStatus.OK);
        when(restTemplate.exchange(anyString(), eq(org.springframework.http.HttpMethod.GET), any(), eq(String.class)))
                .thenReturn(respEntity);

        Catalog catalog = service.getCatalog("token", false);
        assertNotNull(catalog);
    }

    // ---------------- getSectors ----------------

    @Test
    void getSectors_success_withChildren() {
        Map<String, Object> termResponse = new HashMap<>();
        termResponse.put(Constants.RESPONSE_CODE, "OK");
        Map<String, Object> result = new HashMap<>();
        List<Map<String, Object>> terms = new ArrayList<>();

        Map<String, Object> child = new HashMap<>();
        child.put(Constants.IDENTIFIER, "child1");
        child.put(Constants.NAME, "Child1");
        List<Map<String, Object>> children = new ArrayList<>();
        children.add(child);
        // duplicate identifier -> should be skipped
        Map<String, Object> dupChild = new HashMap<>();
        dupChild.put(Constants.IDENTIFIER, "child1");
        dupChild.put(Constants.NAME, "Child1Dup");
        children.add(dupChild);

        Map<String, Object> term = new HashMap<>();
        term.put(Constants.IDENTIFIER, "sector1");
        term.put(Constants.NAME, "Sector1");
        term.put(Constants.IMG_URL_KEY, "img.png");
        term.put(Constants.CHILDREN, children);
        terms.add(term);

        result.put(Constants.TERMS, terms);
        termResponse.put(Constants.RESULT, result);

        when(outboundRequestHandlerServiceImpl.fetchResultUsingPost(anyString(), any(), eq(null)))
                .thenReturn(termResponse);

        SBApiResponse response = service.getSectors();
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertEquals(1, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getSectors_nullTermResponse_returnsEmptySectors() {
        when(outboundRequestHandlerServiceImpl.fetchResultUsingPost(anyString(), any(), eq(null)))
                .thenReturn(null);

        SBApiResponse response = service.getSectors();
        assertEquals(0, response.getResult().get(Constants.COUNT));
    }

    @Test
    void getSectors_exception_returnsInternalServerError() {
        when(outboundRequestHandlerServiceImpl.fetchResultUsingPost(anyString(), any(), eq(null)))
                .thenThrow(new RuntimeException("downstream failure"));

        SBApiResponse response = service.getSectors();
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------------- readSector ----------------

    @Test
    void readSector_success() {
        Map<String, Object> sectorResponse = new HashMap<>();
        sectorResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        Map<String, Object> resultMap = new HashMap<>();
        Map<String, Object> sectorInput = new HashMap<>();
        sectorInput.put(Constants.IDENTIFIER, "sector1");
        sectorInput.put(Constants.NAME, "Sector1");
        resultMap.put(Constants.TERM, sectorInput);
        sectorResponse.put(Constants.RESULT, resultMap);

        when(outboundRequestHandlerServiceImpl.fetchResult(anyString())).thenReturn(sectorResponse);

        SBApiResponse response = service.readSector("sector1");
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getResult().get(Constants.SECTOR));
    }

    @Test
    void readSector_notFound() {
        Map<String, Object> sectorResponse = new HashMap<>();
        sectorResponse.put(Constants.RESPONSE_CODE, "NOT_FOUND");

        when(outboundRequestHandlerServiceImpl.fetchResult(anyString())).thenReturn(sectorResponse);

        SBApiResponse response = service.readSector("sector1");
        assertEquals(HttpStatus.NOT_FOUND, response.getResponseCode());
    }

    @Test
    void readSector_nullResponse_internalServerError() {
        when(outboundRequestHandlerServiceImpl.fetchResult(anyString())).thenReturn(null);

        SBApiResponse response = service.readSector("sector1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void readSector_exception_internalServerError() {
        when(outboundRequestHandlerServiceImpl.fetchResult(anyString())).thenThrow(new RuntimeException("boom"));

        SBApiResponse response = service.readSector("sector1");
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    // ---------------- createSector ----------------

    private Map<String, Object> validSectorCreateRequest(String name) {
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.NAME, name);
        req.put(Constants.IMG_URL_KEY, "img.png");
        request.put(Constants.REQUEST, req);
        return request;
    }

    @Test
    void createSector_invalidRequest_missingParams() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, new HashMap<>());

        SBApiResponse response = service.createSector(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void createSector_readReturnsNotFound_createsSuccessfully() {
        Map<String, Object> request = validSectorCreateRequest("New Sector");

        Map<String, Object> notFoundResp = new HashMap<>();
        notFoundResp.put(Constants.RESPONSE_CODE, "NOT_FOUND");
        Map<String, Object> createResp = new HashMap<>();
        createResp.put(Constants.RESPONSE_CODE, Constants.OK);

        when(outboundRequestHandlerServiceImpl.fetchResult(anyString())).thenReturn(notFoundResp);
        when(outboundRequestHandlerServiceImpl.fetchResultUsingPost(anyString(), any(), eq(null))).thenReturn(createResp);

        SBApiResponse response = service.createSector(request);
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void createSector_readReturnsNotFound_createFails() {
        Map<String, Object> request = validSectorCreateRequest("New Sector");

        Map<String, Object> notFoundResp = new HashMap<>();
        notFoundResp.put(Constants.RESPONSE_CODE, "NOT_FOUND");
        Map<String, Object> createResp = new HashMap<>();
        createResp.put(Constants.RESPONSE_CODE, "ERROR");

        when(outboundRequestHandlerServiceImpl.fetchResult(anyString())).thenReturn(notFoundResp);
        when(outboundRequestHandlerServiceImpl.fetchResultUsingPost(anyString(), any(), eq(null))).thenReturn(createResp);

        SBApiResponse response = service.createSector(request);
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void createSector_alreadyExists() {
        Map<String, Object> request = validSectorCreateRequest("Existing Sector");

        Map<String, Object> okResp = new HashMap<>();
        okResp.put(Constants.RESPONSE_CODE, Constants.OK);
        Map<String, Object> resultMap = new HashMap<>();
        Map<String, Object> sectorInput = new HashMap<>();
        resultMap.put(Constants.TERM, sectorInput);
        okResp.put(Constants.RESULT, resultMap);

        when(outboundRequestHandlerServiceImpl.fetchResult(anyString())).thenReturn(okResp);

        SBApiResponse response = service.createSector(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void createSector_readSectorOtherStatus_internalServerError() {
        Map<String, Object> request = validSectorCreateRequest("Sector X");

        Map<String, Object> otherResp = new HashMap<>();
        otherResp.put(Constants.RESPONSE_CODE, "WEIRD");

        when(outboundRequestHandlerServiceImpl.fetchResult(anyString())).thenReturn(otherResp);

        SBApiResponse response = service.createSector(request);
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------------- createSubSector ----------------

    private Map<String, Object> validSubSectorRequest(List<Map<String, Object>> subSectors) {
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.IDENTIFIER, "fwk_cat_sector1");
        req.put(Constants.SUB_SECTORS, subSectors);
        request.put(Constants.REQUEST, req);
        return request;
    }

    @Test
    void createSubSector_invalidRequest() {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST, new HashMap<>());

        SBApiResponse response = service.createSubSector(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void createSubSector_readNotFound() {
        List<Map<String, Object>> subSectors = new ArrayList<>();
        Map<String, Object> sub = new HashMap<>();
        sub.put(Constants.NAME, "sub1");
        subSectors.add(sub);
        Map<String, Object> request = validSubSectorRequest(subSectors);

        Map<String, Object> notFoundResp = new HashMap<>();
        notFoundResp.put(Constants.RESPONSE_CODE, "NOT_FOUND");
        when(outboundRequestHandlerServiceImpl.fetchResult(anyString())).thenReturn(notFoundResp);

        SBApiResponse response = service.createSubSector(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void createSubSector_success_noExistingChildren() {
        List<Map<String, Object>> subSectors = new ArrayList<>();
        Map<String, Object> sub = new HashMap<>();
        sub.put(Constants.NAME, "sub1");
        subSectors.add(sub);
        Map<String, Object> request = validSubSectorRequest(subSectors);

        Map<String, Object> okResp = new HashMap<>();
        okResp.put(Constants.RESPONSE_CODE, Constants.OK);
        Map<String, Object> resultMap = new HashMap<>();
        Map<String, Object> sectorInput = new HashMap<>();
        sectorInput.put(Constants.IDENTIFIER, "sector1");
        sectorInput.put(Constants.NAME, "Sector1");
        // no children key
        resultMap.put(Constants.TERM, sectorInput);
        okResp.put(Constants.RESULT, resultMap);

        when(outboundRequestHandlerServiceImpl.fetchResult(anyString())).thenReturn(okResp);

        Map<String, Object> createResp = new HashMap<>();
        createResp.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerServiceImpl.fetchResultUsingPost(anyString(), any(), eq(null))).thenReturn(createResp);

        SBApiResponse response = service.createSubSector(request);
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void createSubSector_duplicateNameInExistingChildren_badRequest() {
        List<Map<String, Object>> subSectors = new ArrayList<>();
        Map<String, Object> sub = new HashMap<>();
        sub.put(Constants.NAME, "sub1");
        subSectors.add(sub);
        Map<String, Object> request = validSubSectorRequest(subSectors);

        Map<String, Object> okResp = new HashMap<>();
        okResp.put(Constants.RESPONSE_CODE, Constants.OK);
        Map<String, Object> resultMap = new HashMap<>();
        Map<String, Object> sectorInput = new HashMap<>();
        sectorInput.put(Constants.IDENTIFIER, "sector1");
        sectorInput.put(Constants.NAME, "Sector1");
        List<Map<String, Object>> existingChildren = new ArrayList<>();
        Map<String, Object> existingChild = new HashMap<>();
        existingChild.put(Constants.NAME, "sub1");
        existingChild.put(Constants.IDENTIFIER, "existingSubId");
        existingChildren.add(existingChild);
        sectorInput.put(Constants.CHILDREN, existingChildren);
        resultMap.put(Constants.TERM, sectorInput);
        okResp.put(Constants.RESULT, resultMap);

        when(outboundRequestHandlerServiceImpl.fetchResult(anyString())).thenReturn(okResp);

        SBApiResponse response = service.createSubSector(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    @Test
    void createSubSector_skipsExistingIdentifierSubSector() {
        List<Map<String, Object>> subSectors = new ArrayList<>();
        Map<String, Object> sub = new HashMap<>();
        sub.put(Constants.NAME, "sub1");
        sub.put(Constants.IDENTIFIER, "existingId");
        subSectors.add(sub);
        Map<String, Object> request = validSubSectorRequest(subSectors);

        Map<String, Object> okResp = new HashMap<>();
        okResp.put(Constants.RESPONSE_CODE, Constants.OK);
        Map<String, Object> resultMap = new HashMap<>();
        Map<String, Object> sectorInput = new HashMap<>();
        sectorInput.put(Constants.IDENTIFIER, "sector1");
        sectorInput.put(Constants.NAME, "Sector1");
        resultMap.put(Constants.TERM, sectorInput);
        okResp.put(Constants.RESULT, resultMap);

        when(outboundRequestHandlerServiceImpl.fetchResult(anyString())).thenReturn(okResp);

        SBApiResponse response = service.createSubSector(request);
        // no new sub-sector to create, so no create call needed; should remain default OK
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void createSubSector_createFails_internalServerError() {
        List<Map<String, Object>> subSectors = new ArrayList<>();
        Map<String, Object> sub = new HashMap<>();
        sub.put(Constants.NAME, "sub1");
        subSectors.add(sub);
        Map<String, Object> request = validSubSectorRequest(subSectors);

        Map<String, Object> okResp = new HashMap<>();
        okResp.put(Constants.RESPONSE_CODE, Constants.OK);
        Map<String, Object> resultMap = new HashMap<>();
        Map<String, Object> existingTerm = new HashMap<>();
        resultMap.put(Constants.SECTOR, existingTerm);
        okResp.put(Constants.RESULT, resultMap);

        when(outboundRequestHandlerServiceImpl.fetchResult(anyString())).thenReturn(okResp);

        Map<String, Object> createResp = new HashMap<>();
        createResp.put(Constants.RESPONSE_CODE, "ERROR");
        when(outboundRequestHandlerServiceImpl.fetchResultUsingPost(anyString(), any(), eq(null))).thenReturn(createResp);

        SBApiResponse response = service.createSubSector(request);
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    @Test
    void createSubSector_blankNameInSubSector_returnsBadRequest() {
        List<Map<String, Object>> subSectors = new ArrayList<>();
        Map<String, Object> sub = new HashMap<>();
        sub.put(Constants.NAME, "");
        subSectors.add(sub);
        Map<String, Object> request = validSubSectorRequest(subSectors);

        SBApiResponse response = service.createSubSector(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
    }

    @Test
    void createSubSector_existingChildrenNoMatch_addsNewSubSector() {
        List<Map<String, Object>> subSectors = new ArrayList<>();
        Map<String, Object> sub = new HashMap<>();
        sub.put(Constants.NAME, "sub1");
        subSectors.add(sub);
        Map<String, Object> request = validSubSectorRequest(subSectors);

        Map<String, Object> okResp = new HashMap<>();
        okResp.put(Constants.RESPONSE_CODE, Constants.OK);
        Map<String, Object> resultMap = new HashMap<>();
        Map<String, Object> sectorInput = new HashMap<>();
        sectorInput.put(Constants.IDENTIFIER, "sector1");
        sectorInput.put(Constants.NAME, "Sector1");
        List<Map<String, Object>> existingChildren = new ArrayList<>();
        Map<String, Object> existingChild = new HashMap<>();
        existingChild.put(Constants.NAME, "other");
        existingChild.put(Constants.IDENTIFIER, "existingSubId");
        existingChildren.add(existingChild);
        sectorInput.put(Constants.CHILDREN, existingChildren);
        resultMap.put(Constants.TERM, sectorInput);
        okResp.put(Constants.RESULT, resultMap);

        when(outboundRequestHandlerServiceImpl.fetchResult(anyString())).thenReturn(okResp);

        Map<String, Object> createResp = new HashMap<>();
        createResp.put(Constants.RESPONSE_CODE, Constants.OK);
        when(outboundRequestHandlerServiceImpl.fetchResultUsingPost(anyString(), any(), eq(null))).thenReturn(createResp);

        SBApiResponse response = service.createSubSector(request);
        assertEquals(HttpStatus.OK, response.getResponseCode());
    }

    @Test
    void createSubSector_readSectorFails_internalServerError() {
        List<Map<String, Object>> subSectors = new ArrayList<>();
        Map<String, Object> sub = new HashMap<>();
        sub.put(Constants.NAME, "sub1");
        subSectors.add(sub);
        Map<String, Object> request = validSubSectorRequest(subSectors);

        // fetchResult returns null -> readSector internally yields INTERNAL_SERVER_ERROR,
        // which falls into createSubSector's final "else" branch.
        when(outboundRequestHandlerServiceImpl.fetchResult(anyString())).thenReturn(null);

        SBApiResponse response = service.createSubSector(request);
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getResponseCode());
    }

    // ---------------- validateSectorCreateReq (missing-param branches via createSector) ----------------

    @Test
    void createSector_missingNameOnly_returnsBadRequestWithMissingParamsMsg() {
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.IMG_URL_KEY, "img.png");
        request.put(Constants.REQUEST, req);

        SBApiResponse response = service.createSector(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertTrue(response.getParams().getErrmsg().contains(Constants.NAME));
    }

    @Test
    void createSector_missingImgUrlOnly_returnsBadRequestWithMissingParamsMsg() {
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.NAME, "Sector Y");
        request.put(Constants.REQUEST, req);

        SBApiResponse response = service.createSector(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertTrue(response.getParams().getErrmsg().contains(Constants.IMG_URL_KEY));
    }

    // ---------------- validateSubSectorCreateReq (missing-param branches via createSubSector) ----------------

    @Test
    void createSubSector_missingIdentifierOnly_returnsBadRequest() {
        List<Map<String, Object>> subSectors = new ArrayList<>();
        Map<String, Object> sub = new HashMap<>();
        sub.put(Constants.NAME, "sub1");
        subSectors.add(sub);

        Map<String, Object> request = new HashMap<>();
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.SUB_SECTORS, subSectors);
        request.put(Constants.REQUEST, req);

        SBApiResponse response = service.createSubSector(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertTrue(response.getParams().getErrmsg().contains(Constants.IDENTIFIER));
    }

    @Test
    void createSubSector_missingSubSectors_returnsBadRequest() {
        Map<String, Object> request = new HashMap<>();
        Map<String, Object> req = new HashMap<>();
        req.put(Constants.IDENTIFIER, "fwk_cat_sector1");
        request.put(Constants.REQUEST, req);

        SBApiResponse response = service.createSubSector(request);
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertTrue(response.getParams().getErrmsg().contains(Constants.SUB_SECTORS));
    }
}
