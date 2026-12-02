package org.sunbird.digilocker.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestTemplate;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.service.ContentService;
import org.sunbird.common.service.OutboundRequestHandlerServiceImpl;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.digilocker.model.PullDocResponse;
import org.sunbird.digilocker.model.PullURIResponse;
import org.sunbird.user.service.UserUtilityService;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.when;

class DigiLockerIntegrationServiceImplTest {

    private static final String API_KEY = "testApiKey";

    @Mock private UserUtilityService userUtilityService;
    @Mock private CassandraOperation cassandraOperation;
    @Mock private RestTemplate restTemplate;
    @Mock private OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    @Mock private CbExtServerProperties serverProperties;
    @Mock private ContentService contentService;

    private DigiLockerIntegrationServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new DigiLockerIntegrationServiceImpl();
        setField("userUtilityService", userUtilityService);
        setField("cassandraOperation", cassandraOperation);
        setField("restTemplate", restTemplate);
        setField("outboundRequestHandlerService", outboundRequestHandlerService);
        setField("serverProperties", serverProperties);
        setField("objectMapper", new com.fasterxml.jackson.databind.ObjectMapper());
        setField("contentService", contentService);

        when(serverProperties.getDigiLockerAPIKey()).thenReturn(API_KEY);
        when(serverProperties.getDigiLockerIssuerId()).thenReturn("ISSUER");
        when(serverProperties.getCertificateGeneratorServiceHost()).thenReturn("http://cert-host");
        when(serverProperties.getCertificateGeneratorDownloadUrl()).thenReturn("/download/");
        when(serverProperties.getPdfGeneratorServiceBaseUrl()).thenReturn("http://pdf-host");
        when(serverProperties.getPdfGeneratorSvgToPdfUrl()).thenReturn("/svgToPdf");
    }

    private void setField(String name, Object value) throws Exception {
        Field field = DigiLockerIntegrationServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(service, value);
    }

    // ---------- helpers ----------

    private String computeHmac(String requestBody, String apiKey) throws Exception {
        Mac sha256Hmac = Mac.getInstance("HmacSHA256");
        SecretKeySpec secretKey = new SecretKeySpec(apiKey.getBytes(StandardCharsets.UTF_8), "HmacSHA256");
        sha256Hmac.init(secretKey);
        byte[] hmacBytes = sha256Hmac.doFinal(requestBody.getBytes());
        StringBuilder hexString = new StringBuilder();
        for (byte b : hmacBytes) {
            String hex = Integer.toHexString(0xff & b);
            if (hex.length() == 1) hexString.append('0');
            hexString.append(hex);
        }
        byte[] base64EncodedHmacBytes = Base64.getEncoder().encode(hexString.toString().getBytes(StandardCharsets.UTF_8));
        return new String(base64EncodedHmacBytes);
    }

    private String buildUriRequestXml(String txn, String dob, String digiLockerId, String docType, String mobile,
                                       String fullName, String certificateAccessCode) {
        return "<PullURIRequest><format>XML</format><orgId>org1</orgId><ts>2023-01-01T10:00:00.000Z</ts><txn>" + txn
                + "</txn><ver>1.0</ver><DocDetails><DOB>" + dob + "</DOB><DigiLockerId>" + digiLockerId
                + "</DigiLockerId><DocType>" + docType + "</DocType><mobile_no>" + mobile + "</mobile_no><FullName>"
                + fullName + "</FullName><CertificateAccessCode>" + certificateAccessCode
                + "</CertificateAccessCode></DocDetails></PullURIRequest>";
    }

    private String buildDocRequestXml(String txn, String digiLockerId, String uri) {
        return "<PullDocRequest><format>XML</format><orgId>org1</orgId><ts>2023-01-01T10:00:00.000Z</ts><txn>" + txn
                + "</txn><ver>1.0</ver><DocDetails><DigiLockerId>" + digiLockerId + "</DigiLockerId><URI>" + uri
                + "</URI></DocDetails></PullDocRequest>";
    }

    private Map<String, Object> userInfoMap(String identifier, String firstName, String channel,
                                             Map<String, Object> profileDetails) {
        Map<String, Object> map = new HashMap<>();
        map.put(Constants.IDENTIFIER, identifier);
        map.put(Constants.FIRSTNAME, firstName);
        map.put(Constants.CHANNEL, channel);
        map.put(Constants.PROFILE_DETAILS, profileDetails);
        return map;
    }

    private Map<String, Object> profileDetailsMap(String dob, String gender) {
        Map<String, Object> personal = new HashMap<>();
        personal.put(Constants.DOB, dob);
        personal.put(Constants.GENDER, gender);
        Map<String, Object> profile = new HashMap<>();
        profile.put(Constants.PERSONAL_DETAILS, personal);
        return profile;
    }

    private Map<String, Object> enrollmentRecord(String courseId, String token, String certificateIdentifier,
                                                  String certificateName, String lastIssuedOn) {
        Map<String, Object> cert = new HashMap<>();
        cert.put("token", token);
        cert.put(Constants.IDENTIFIER, certificateIdentifier);
        cert.put(Constants.NAME, certificateName);
        cert.put(Constants.LAST_ISSUED_ON, lastIssuedOn);
        List<Map<String, Object>> certs = new ArrayList<>();
        certs.add(cert);
        Map<String, Object> enrollment = new HashMap<>();
        enrollment.put(Constants.COURSE_ID, courseId);
        enrollment.put(Constants.ISSUED_USER_CERTIFICATE, certs);
        return enrollment;
    }

    private void stubEnrollmentRecords(List<Map<String, Object>> records) {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD_COURSES),
                eq(Constants.TABLE_USER_ENROLMENT_V2), anyMap(), anyList())).thenReturn(records);
    }

    private void stubDigiLockerLookup(List<Map<String, Object>> records) {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD),
                eq(Constants.TABLE_DIGILOCKER_DOC_INFO), anyMap(), isNull())).thenReturn(records);
    }

    private void stubSuccessfulCertificateGeneration() {
        Map<String, Object> certificateInfo = new HashMap<>();
        certificateInfo.put("printUri", "http://svg-uri");
        Map<String, Object> fetchResultResponse = new HashMap<>();
        fetchResultResponse.put(Constants.RESPONSE_CODE, Constants.OK);
        fetchResultResponse.put(Constants.RESULT, certificateInfo);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(fetchResultResponse);

        ResponseEntity<byte[]> pdfResponse = new ResponseEntity<>("pdf-bytes".getBytes(StandardCharsets.UTF_8), HttpStatus.OK);
        when(restTemplate.exchange(anyString(), eq(HttpMethod.POST), any(HttpEntity.class), eq(byte[].class)))
                .thenReturn(pdfResponse);
    }

    private void stubContentServiceEmpty() {
        when(contentService.readContentFromCache(anyString(), anyList())).thenReturn(new HashMap<>());
    }

    private void stubContentServiceWithName(String name) {
        Map<String, Object> content = new HashMap<>();
        content.put(Constants.NAME, name);
        when(contentService.readContentFromCache(anyString(), anyList())).thenReturn(content);
    }

    // ---------- generateURIResponse ----------

    @Test
    void generateURIResponse_invalidHmac_returnsStatus0() {
        String requestBody = buildUriRequestXml("txn1", "01-01-2000", "dl1", "OUCER", "9999999999", "Test User", "ACC1");

        PullURIResponse response = service.generateURIResponse("wrong-hmac", requestBody);

        assertEquals("0", response.getResponseStatus().getStatus());
        assertEquals("Document is not available.", response.getDocDetails().getDocContent());
    }

    @Test
    void generateURIResponse_malformedXml_returnsStatus0() throws Exception {
        String requestBody = "<PullURIRequest><unterminated>";
        String hmac = computeHmac(requestBody, API_KEY);

        PullURIResponse response = service.generateURIResponse(hmac, requestBody);

        assertEquals("0", response.getResponseStatus().getStatus());
        assertEquals("Document is not available.", response.getDocDetails().getDocContent());
    }

    @Test
    void generateURIResponse_emptyUserInfo_returnsStatus0() throws Exception {
        String requestBody = buildUriRequestXml("txn1", "01-01-2000", "dl1", "OUCER", "9999999999", "Test User", "ACC1");
        String hmac = computeHmac(requestBody, API_KEY);
        when(userUtilityService.getUserDetails(eq(Constants.PHONE), anyString())).thenReturn(new HashMap<>());

        PullURIResponse response = service.generateURIResponse(hmac, requestBody);

        assertEquals("0", response.getResponseStatus().getStatus());
        assertEquals("Document is not available.", response.getDocDetails().getDocContent());
    }

    @Test
    void generateURIResponse_blankCertificateAccessCode_returnsStatus0() throws Exception {
        String requestBody = buildUriRequestXml("txn1", "01-01-2000", "dl1", "OUCER", "9999999999", "Test User", "");
        String hmac = computeHmac(requestBody, API_KEY);
        when(userUtilityService.getUserDetails(eq(Constants.PHONE), anyString()))
                .thenReturn(userInfoMap("user1", "John", "channel1", profileDetailsMap("01-01-1990", "M")));

        PullURIResponse response = service.generateURIResponse(hmac, requestBody);

        assertEquals("0", response.getResponseStatus().getStatus());
    }

    @Test
    void generateURIResponse_blankUserId_returnsStatus0() throws Exception {
        String requestBody = buildUriRequestXml("txn1", "01-01-2000", "dl1", "OUCER", "9999999999", "Test User", "ACC1");
        String hmac = computeHmac(requestBody, API_KEY);
        when(userUtilityService.getUserDetails(eq(Constants.PHONE), anyString()))
                .thenReturn(userInfoMap("", "John", "channel1", profileDetailsMap("01-01-1990", "M")));

        PullURIResponse response = service.generateURIResponse(hmac, requestBody);

        assertEquals("0", response.getResponseStatus().getStatus());
    }

    @Test
    void generateURIResponse_enrollmentListEmpty_returnsStatus0() throws Exception {
        String requestBody = buildUriRequestXml("txn1", "01-01-2000", "dl1", "OUCER", "9999999999", "Test User", "ACC1");
        String hmac = computeHmac(requestBody, API_KEY);
        when(userUtilityService.getUserDetails(eq(Constants.PHONE), anyString()))
                .thenReturn(userInfoMap("user1", "John", "channel1", profileDetailsMap("01-01-1990", "M")));
        stubEnrollmentRecords(new ArrayList<>());

        PullURIResponse response = service.generateURIResponse(hmac, requestBody);

        assertEquals("0", response.getResponseStatus().getStatus());
    }

    @Test
    void generateURIResponse_noMatchingAccessToken_returnsStatus0() throws Exception {
        String requestBody = buildUriRequestXml("txn1", "01-01-2000", "dl1", "OUCER", "9999999999", "Test User", "ACC1");
        String hmac = computeHmac(requestBody, API_KEY);
        when(userUtilityService.getUserDetails(eq(Constants.PHONE), anyString()))
                .thenReturn(userInfoMap("user1", "John", "channel1", profileDetailsMap("01-01-1990", "M")));
        List<Map<String, Object>> records = new ArrayList<>();
        records.add(enrollmentRecord("course1", "OTHER-TOKEN", "certId1", "certName1", "2023-01-01T10:00:00.000+0000"));
        stubEnrollmentRecords(records);

        PullURIResponse response = service.generateURIResponse(hmac, requestBody);

        assertEquals("0", response.getResponseStatus().getStatus());
    }

    @Test
    void generateURIResponse_multipleMatchingTokens_returnsStatus0() throws Exception {
        String requestBody = buildUriRequestXml("txn1", "01-01-2000", "dl1", "OUCER", "9999999999", "Test User", "ACC1");
        String hmac = computeHmac(requestBody, API_KEY);
        when(userUtilityService.getUserDetails(eq(Constants.PHONE), anyString()))
                .thenReturn(userInfoMap("user1", "John", "channel1", profileDetailsMap("01-01-1990", "M")));
        List<Map<String, Object>> records = new ArrayList<>();
        records.add(enrollmentRecord("course1", "ACC1", "certId1", "certName1", "2023-01-01T10:00:00.000+0000"));
        records.add(enrollmentRecord("course2", "ACC1", "certId2", "certName2", "2023-02-01T10:00:00.000+0000"));
        stubEnrollmentRecords(records);

        PullURIResponse response = service.generateURIResponse(hmac, requestBody);

        assertEquals("0", response.getResponseStatus().getStatus());
    }

    @Test
    void generateURIResponse_fullSuccess_newLookup_insertSucceeds() throws Exception {
        String requestBody = buildUriRequestXml("txn1", "01-01-2000", "dl1", "OUCER", "9999999999", "Test User", "ACC1");
        String hmac = computeHmac(requestBody, API_KEY);
        when(userUtilityService.getUserDetails(eq(Constants.PHONE), anyString()))
                .thenReturn(userInfoMap("user1", "John", "channel1", profileDetailsMap("01-01-1990", "M")));
        List<Map<String, Object>> records = new ArrayList<>();
        records.add(enrollmentRecord("course1", "ACC1", "certId1", "certName1", "2023-01-01T10:00:00.000+0000"));
        stubEnrollmentRecords(records);
        stubDigiLockerLookup(new ArrayList<>());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_DIGILOCKER_DOC_INFO), anyMap()))
                .thenReturn(insertResponse);

        stubSuccessfulCertificateGeneration();
        stubContentServiceWithName("Sample Course");

        PullURIResponse response = service.generateURIResponse(hmac, requestBody);

        assertEquals("1", response.getResponseStatus().getStatus());
        assertNotNull(response.getDocDetails().getDocContent());
        assertNotNull(response.getDocDetails().getDataContent());
        assertEquals("Sample Course", response.getDocDetails().getDocDescription());
        assertTrue(response.getDocDetails().getURI().contains("ISSUER"));
    }

    @Test
    void generateURIResponse_fullSuccess_existingLookup_skipsInsert() throws Exception {
        String requestBody = buildUriRequestXml("txn1", "01-01-2000", "dl1", "OUCER", "9999999999", "Test User", "ACC1");
        String hmac = computeHmac(requestBody, API_KEY);
        when(userUtilityService.getUserDetails(eq(Constants.PHONE), anyString()))
                .thenReturn(userInfoMap("user1", "John", "channel1", profileDetailsMap("01-01-1990", "M")));
        List<Map<String, Object>> records = new ArrayList<>();
        records.add(enrollmentRecord("course1", "ACC1", "certId1", "certName1", "2023-01-01T10:00:00.000+0000"));
        stubEnrollmentRecords(records);
        List<Map<String, Object>> existingLookup = new ArrayList<>();
        Map<String, Object> existing = new HashMap<>();
        existing.put(Constants.DOC_ID, "existingDocId");
        existingLookup.add(existing);
        stubDigiLockerLookup(existingLookup);

        stubSuccessfulCertificateGeneration();
        stubContentServiceEmpty();

        PullURIResponse response = service.generateURIResponse(hmac, requestBody);

        assertEquals("1", response.getResponseStatus().getStatus());
    }

    @Test
    void generateURIResponse_insertFails_returnsStatus0() throws Exception {
        String requestBody = buildUriRequestXml("txn1", "01-01-2000", "dl1", "OUCER", "9999999999", "Test User", "ACC1");
        String hmac = computeHmac(requestBody, API_KEY);
        when(userUtilityService.getUserDetails(eq(Constants.PHONE), anyString()))
                .thenReturn(userInfoMap("user1", "John", "channel1", profileDetailsMap("01-01-1990", "M")));
        List<Map<String, Object>> records = new ArrayList<>();
        records.add(enrollmentRecord("course1", "ACC1", "certId1", "certName1", "2023-01-01T10:00:00.000+0000"));
        stubEnrollmentRecords(records);
        stubDigiLockerLookup(new ArrayList<>());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.FAILED);
        when(cassandraOperation.insertRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_DIGILOCKER_DOC_INFO), anyMap()))
                .thenReturn(insertResponse);

        PullURIResponse response = service.generateURIResponse(hmac, requestBody);

        assertEquals("0", response.getResponseStatus().getStatus());
    }

    @Test
    void generateURIResponse_certificateGenerationFails_returnsStatus0() throws Exception {
        String requestBody = buildUriRequestXml("txn1", "01-01-2000", "dl1", "OUCER", "9999999999", "Test User", "ACC1");
        String hmac = computeHmac(requestBody, API_KEY);
        when(userUtilityService.getUserDetails(eq(Constants.PHONE), anyString()))
                .thenReturn(userInfoMap("user1", "John", "channel1", profileDetailsMap("01-01-1990", "M")));
        List<Map<String, Object>> records = new ArrayList<>();
        records.add(enrollmentRecord("course1", "ACC1", "certId1", "certName1", "2023-01-01T10:00:00.000+0000"));
        stubEnrollmentRecords(records);
        stubDigiLockerLookup(new ArrayList<>());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_DIGILOCKER_DOC_INFO), anyMap()))
                .thenReturn(insertResponse);

        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(null);

        PullURIResponse response = service.generateURIResponse(hmac, requestBody);

        assertEquals("0", response.getResponseStatus().getStatus());
    }

    @Test
    void generateURIResponse_noProfileDetails_logsAndContinues() throws Exception {
        String requestBody = buildUriRequestXml("txn1", "01-01-2000", "dl1", "OUCER", "9999999999", "Test User", "ACC1");
        String hmac = computeHmac(requestBody, API_KEY);
        when(userUtilityService.getUserDetails(eq(Constants.PHONE), anyString()))
                .thenReturn(userInfoMap("user1", "John", "channel1", null));
        List<Map<String, Object>> records = new ArrayList<>();
        records.add(enrollmentRecord("course1", "ACC1", "certId1", "certName1", "2023-01-01T10:00:00.000+0000"));
        stubEnrollmentRecords(records);
        stubDigiLockerLookup(new ArrayList<>());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_DIGILOCKER_DOC_INFO), anyMap()))
                .thenReturn(insertResponse);
        stubSuccessfulCertificateGeneration();
        stubContentServiceEmpty();

        PullURIResponse response = service.generateURIResponse(hmac, requestBody);

        assertNotNull(response);
    }

    @Test
    void generateURIResponse_malformedLastIssuedOn_parseExceptionHandled() throws Exception {
        String requestBody = buildUriRequestXml("txn1", "01-01-2000", "dl1", "OUCER", "9999999999", "Test User", "ACC1");
        String hmac = computeHmac(requestBody, API_KEY);
        when(userUtilityService.getUserDetails(eq(Constants.PHONE), anyString()))
                .thenReturn(userInfoMap("user1", "John", "channel1", profileDetailsMap("01-01-1990", "M")));
        List<Map<String, Object>> records = new ArrayList<>();
        records.add(enrollmentRecord("course1", "ACC1", "certId1", "certName1", "not-a-date"));
        stubEnrollmentRecords(records);
        stubDigiLockerLookup(new ArrayList<>());

        SBApiResponse insertResponse = new SBApiResponse();
        insertResponse.put(Constants.RESPONSE, Constants.SUCCESS);
        when(cassandraOperation.insertRecord(eq(Constants.KEYSPACE_SUNBIRD), eq(Constants.TABLE_DIGILOCKER_DOC_INFO), anyMap()))
                .thenReturn(insertResponse);

        PullURIResponse response = service.generateURIResponse(hmac, requestBody);

        assertNotNull(response);
    }

    @Test
    void generateURIResponse_unexpectedException_returnsStatus0() throws Exception {
        String requestBody = buildUriRequestXml("txn1", "01-01-2000", "dl1", "OUCER", "9999999999", "Test User", "ACC1");
        String hmac = computeHmac(requestBody, API_KEY);
        when(userUtilityService.getUserDetails(eq(Constants.PHONE), anyString()))
                .thenThrow(new RuntimeException("downstream failure"));

        PullURIResponse response = service.generateURIResponse(hmac, requestBody);

        assertEquals("0", response.getResponseStatus().getStatus());
        assertEquals("Document is not available.", response.getDocDetails().getDocContent());
    }

    // ---------- generateDocResponse ----------

    @Test
    void generateDocResponse_invalidHmac_returnsStatus0() {
        String requestBody = buildDocRequestXml("txn1", "dl1", "ISSUER-OUCER-abcd1234");

        PullDocResponse response = service.generateDocResponse("wrong-hmac", requestBody);

        assertEquals("0", response.getResponseStatus().getStatus());
        assertEquals("Document is not available.", response.getDocDetails().getDocContent());
    }

    @Test
    void generateDocResponse_malformedXml_returnsStatus0() throws Exception {
        String requestBody = "<PullDocRequest><unterminated>";
        String hmac = computeHmac(requestBody, API_KEY);

        PullDocResponse response = service.generateDocResponse(hmac, requestBody);

        assertEquals("0", response.getResponseStatus().getStatus());
    }

    @Test
    void generateDocResponse_lookupNotFound_returnsStatus0() throws Exception {
        String requestBody = buildDocRequestXml("txn1", "dl1", "ISSUER-OUCER-abcd1234");
        String hmac = computeHmac(requestBody, API_KEY);
        stubDigiLockerLookup(new ArrayList<>());

        PullDocResponse response = service.generateDocResponse(hmac, requestBody);

        assertEquals("0", response.getResponseStatus().getStatus());
        assertEquals("Document is not available.", response.getDocDetails().getDocContent());
    }

    @Test
    void generateDocResponse_certificateGenerationFails_returnsStatus0() throws Exception {
        String requestBody = buildDocRequestXml("txn1", "dl1", "ISSUER-OUCER-abcd1234");
        String hmac = computeHmac(requestBody, API_KEY);
        Map<String, Object> lookup = new HashMap<>();
        lookup.put(Constants.CERTIFICATE_ID, "certId1");
        lookup.put(Constants.USER_ID, "user1");
        List<Map<String, Object>> lookups = new ArrayList<>();
        lookups.add(lookup);
        stubDigiLockerLookup(lookups);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(null);

        PullDocResponse response = service.generateDocResponse(hmac, requestBody);

        assertEquals("0", response.getResponseStatus().getStatus());
    }

    @Test
    void generateDocResponse_userInfoMissing_returnsStatus0() throws Exception {
        String requestBody = buildDocRequestXml("txn1", "dl1", "ISSUER-OUCER-abcd1234");
        String hmac = computeHmac(requestBody, API_KEY);
        Map<String, Object> lookup = new HashMap<>();
        lookup.put(Constants.CERTIFICATE_ID, "certId1");
        lookup.put(Constants.USER_ID, "user1");
        lookup.put(Constants.COURSE_ID, "course1");
        List<Map<String, Object>> lookups = new ArrayList<>();
        lookups.add(lookup);
        stubDigiLockerLookup(lookups);
        stubSuccessfulCertificateGeneration();
        when(userUtilityService.getUserDetails(eq(Constants.IDENTIFIER), anyString())).thenReturn(new HashMap<>());

        PullDocResponse response = service.generateDocResponse(hmac, requestBody);

        assertEquals("0", response.getResponseStatus().getStatus());
    }

    @Test
    void generateDocResponse_fullSuccess() throws Exception {
        String requestBody = buildDocRequestXml("txn1", "dl1", "ISSUER-OUCER-abcd1234");
        String hmac = computeHmac(requestBody, API_KEY);
        Map<String, Object> lookup = new HashMap<>();
        lookup.put(Constants.CERTIFICATE_ID, "certId1");
        lookup.put(Constants.USER_ID, "user1");
        lookup.put(Constants.COURSE_ID, "course1");
        lookup.put(Constants.ACCESS_TOKEN, "ACC1");
        lookup.put(Constants.CERTIFICATE_NAME, "certName1");
        lookup.put(Constants.LAST_ISSUED_ON, new java.util.Date());
        List<Map<String, Object>> lookups = new ArrayList<>();
        lookups.add(lookup);
        stubDigiLockerLookup(lookups);
        stubSuccessfulCertificateGeneration();
        when(userUtilityService.getUserDetails(eq(Constants.IDENTIFIER), anyString()))
                .thenReturn(userInfoMap("user1", "John", "channel1", profileDetailsMap("01-01-1990", "M")));
        stubContentServiceWithName("Sample Course");

        PullDocResponse response = service.generateDocResponse(hmac, requestBody);

        assertEquals("1", response.getResponseStatus().getStatus());
        assertNotNull(response.getDocDetails().getDocContent());
        assertNotNull(response.getDocDetails().getDataContent());
        assertEquals("Sample Course", response.getDocDetails().getDocDescription());
    }

    @Test
    void generateDocResponse_malformedUri_unexpectedException_returnsStatus0() throws Exception {
        String requestBody = buildDocRequestXml("txn1", "dl1", "no-dashes-here");
        String hmac = computeHmac(requestBody, API_KEY);

        PullDocResponse response = service.generateDocResponse(hmac, requestBody);

        assertEquals("0", response.getResponseStatus().getStatus());
    }

    // ---------- public helper methods ----------

    @Test
    void generatePdfFromSvg_success_returnsBytes() throws Exception {
        ResponseEntity<byte[]> pdfResponse = new ResponseEntity<>("pdf-bytes".getBytes(StandardCharsets.UTF_8), HttpStatus.OK);
        when(restTemplate.exchange(anyString(), eq(HttpMethod.POST), any(HttpEntity.class), eq(byte[].class)))
                .thenReturn(pdfResponse);

        byte[] result = service.generatePdfFromSvg("<svg></svg>");

        assertNotNull(result);
        assertEquals("pdf-bytes", new String(result, StandardCharsets.UTF_8));
    }

    @Test
    void generatePdfFromSvg_nonOkStatus_returnsNull() throws Exception {
        ResponseEntity<byte[]> pdfResponse = new ResponseEntity<>(HttpStatus.INTERNAL_SERVER_ERROR);
        when(restTemplate.exchange(anyString(), eq(HttpMethod.POST), any(HttpEntity.class), eq(byte[].class)))
                .thenReturn(pdfResponse);

        byte[] result = service.generatePdfFromSvg("<svg></svg>");

        assertNull(result);
    }

    @Test
    void generatePdfFromSvg_exceptionThrown_returnsNull() throws Exception {
        when(restTemplate.exchange(anyString(), eq(HttpMethod.POST), any(HttpEntity.class), eq(byte[].class)))
                .thenThrow(new RuntimeException("connection refused"));

        byte[] result = service.generatePdfFromSvg("<svg></svg>");

        assertNull(result);
    }

    @Test
    void convertObjectToJsonBytes_returnsSerializedBytes() throws Exception {
        Map<String, Object> obj = new HashMap<>();
        obj.put("key", "value");

        byte[] result = service.convertObjectToJsonBytes(obj);

        assertNotNull(result);
        assertTrue(new String(result, StandardCharsets.UTF_8).contains("key"));
    }

    // ---------- getCertificate (private, invoked via reflection) ----------

    @Test
    void getCertificate_pdfGenerationReturnsNullBody_logsAndReturnsNull() throws Exception {
        when(serverProperties.getCertificateGeneratorServiceHost()).thenReturn("http://cert-host");
        when(serverProperties.getCertificateGeneratorDownloadUrl()).thenReturn("/download/");

        Map<String, Object> certificateInfo = new HashMap<>();
        certificateInfo.put("printUri", "<svg></svg>");
        Map<String, Object> result = new HashMap<>();
        result.put(Constants.RESPONSE_CODE, Constants.OK);
        result.put(Constants.RESULT, certificateInfo);
        when(outboundRequestHandlerService.fetchResult(anyString())).thenReturn(result);

        // generatePdfFromSvg() returns null when the downstream service responds 200 OK with an
        // empty body, exercising the "pdf bytes are null" logging branch inside getCertificate().
        when(restTemplate.exchange(anyString(), eq(HttpMethod.POST), any(HttpEntity.class), eq(byte[].class)))
                .thenReturn(ResponseEntity.ok(null));

        java.lang.reflect.Method method = DigiLockerIntegrationServiceImpl.class
                .getDeclaredMethod("getCertificate", String.class);
        method.setAccessible(true);
        Object certificate = method.invoke(service, "cert1");

        assertNull(certificate);
    }
}
