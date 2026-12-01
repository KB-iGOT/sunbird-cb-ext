package org.sunbird.profile.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockMultipartFile;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.Constants;
import org.sunbird.profile.service.ProfileService;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ProfileControllerTest {

    @Mock
    private ProfileService profileService;

    private ProfileController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        controller = new ProfileController();
        setField("profileService", profileService);
    }

    private void setField(String name, Object value) throws Exception {
        java.lang.reflect.Field field = ProfileController.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(controller, value);
    }

    private SBApiResponse okResponse() {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.OK);
        return response;
    }

    private Map<String, Object> emptyRequest() {
        return new HashMap<>();
    }

    @Test
    void profileUpdate_delegatesAndReturnsResponse() {
        SBApiResponse serviceResponse = okResponse();
        when(profileService.profileUpdate(anyMap(), eq("userTok"), eq("authTok"), eq("root1"))).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.profileUpdate("userTok", "authTok", "root1", emptyRequest());

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(serviceResponse, response.getBody());
    }

    @Test
    void orgProfileUpdate_delegatesAndReturnsResponse() throws Exception {
        SBApiResponse serviceResponse = okResponse();
        when(profileService.orgProfileUpdate(anyMap())).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.orgProfileUpdate(emptyRequest());

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void orgProfileRead_delegatesAndReturnsResponse() throws Exception {
        SBApiResponse serviceResponse = okResponse();
        when(profileService.orgProfileRead("org1")).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.orgProfileRead("org1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(profileService).orgProfileRead("org1");
    }

    @Test
    void userBasicInfo_delegatesAndReturnsResponse() {
        SBApiResponse serviceResponse = okResponse();
        when(profileService.userBasicInfo("user1")).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.userBasicInfo("user1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void parichayProfileUpdate_delegatesAndReturnsResponse() {
        SBApiResponse serviceResponse = okResponse();
        when(profileService.userBasicProfileUpdate(anyMap(), eq("userTok"))).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.parichayProfileUpdate("userTok", emptyRequest());

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void userAutoComplete_delegatesAndReturnsResponse() {
        SBApiResponse serviceResponse = okResponse();
        when(profileService.userAutoComplete("term")).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.userAutoComplete("term");

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void userMdoAutoComplete_delegatesAndReturnsResponse() {
        SBApiResponse serviceResponse = okResponse();
        when(profileService.userAdminAutoComplete("term", "root1")).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.userMdoAutoComplete("term", "root1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void userSignup_delegatesAndReturnsResponse() {
        SBApiResponse serviceResponse = okResponse();
        when(profileService.userSignup(anyMap())).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.userSignup(emptyRequest());

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void bulkUpload_decodesChannelAndDelegates() throws Exception {
        SBApiResponse serviceResponse = okResponse();
        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", "a,b".getBytes());
        when(profileService.bulkUpload(any(), eq("root1"), eq("channel name"), eq("user1"), eq("tok"))).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.bulkUpload(file, "root1", "channel%20name", "user1", "tok");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(profileService).bulkUpload(any(), eq("root1"), eq("channel name"), eq("user1"), eq("tok"));
    }

    @Test
    void getBulkUploadDetails_delegatesAndReturnsResponse() {
        SBApiResponse serviceResponse = okResponse();
        when(profileService.getBulkUploadDetails("org1")).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.getBulkUploadDetails("org1");

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void getUserEnrollmentReport_delegatesAndReturnsResponse() {
        SBApiResponse serviceResponse = okResponse();
        when(profileService.getUserEnrollmentReport()).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.getUserEnrollmentReport();

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void generateUserReport_delegatesAndReturnsResponse() {
        SBApiResponse serviceResponse = okResponse();
        when(profileService.getUserReport()).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.generateUserReport();

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void downloadFile_delegatesRawResponseEntity() {
        ResponseEntity<org.springframework.core.io.Resource> fileResponse =
                new ResponseEntity<>(new ByteArrayResource("data".getBytes()), HttpStatus.OK);
        when(profileService.downloadFile("report.csv")).thenReturn(fileResponse);

        ResponseEntity<?> response = controller.downloadFile("report.csv");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNotNull(response.getBody());
    }

    @Test
    void getGroupList_delegatesAndReturnsResponse() throws Exception {
        SBApiResponse serviceResponse = okResponse();
        when(profileService.getGroupList()).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.getGroupList();

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void profileMDOAdminUpdate_delegatesWithAdditionalValidationFalse() throws Exception {
        SBApiResponse serviceResponse = okResponse();
        when(profileService.profileMDOAdminUpdate(anyMap(), eq("userTok"), eq("authTok"), eq("root1"), eq(false)))
                .thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.profileMDOAdminUpdate("userTok", "authTok", "root1", emptyRequest());

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void profileExternalSystemUpdate_delegatesAndReturnsResponse() {
        SBApiResponse serviceResponse = okResponse();
        when(profileService.profileExternalSystemUpdate(anyMap(), eq("userTok"))).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.profileExternalSystemUpdate("userTok", emptyRequest());

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void profileUpdateV2_delegatesAndReturnsResponse() {
        SBApiResponse serviceResponse = okResponse();
        when(profileService.profileUpdateV2(anyMap(), eq("userTok"), eq("authTok"), eq("root1"))).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.profileUpdateV2("userTok", "authTok", "root1", emptyRequest());

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void bulkUploadV2_decodesChannelAndDelegates() throws Exception {
        SBApiResponse serviceResponse = okResponse();
        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", "a,b".getBytes());
        when(profileService.bulkUploadV2(any(), eq("root1"), eq("channel name"), eq("user1"), eq("tok"))).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.bulkUploadV2(file, "root1", "channel%20name", "user1", "tok");

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void privateAdminUpdate_delegatesWithNullUserTokenAndAdditionalValidationFalse() throws Exception {
        SBApiResponse serviceResponse = okResponse();
        when(profileService.profileMDOAdminUpdate(anyMap(), eq(null), eq("authTok"), eq("root1"), eq(false)))
                .thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.privateAdminUpdate("authTok", "root1", emptyRequest());

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void userPrivateUpdateSupport_delegatesWithAdditionalValidationTrue() throws Exception {
        SBApiResponse serviceResponse = okResponse();
        when(profileService.profileMDOAdminUpdate(anyMap(), eq(null), eq("authTok"), eq(null), eq(true)))
                .thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.userPrivateUpdateSupport("authTok", emptyRequest());

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void bulkUploadBySuperAdmin_decodesChildChannelAndDelegates() throws Exception {
        SBApiResponse serviceResponse = okResponse();
        MockMultipartFile file = new MockMultipartFile("file", "data.csv", "text/csv", "a,b".getBytes());
        when(profileService.bulkUploadBySuperAdmin(any(), eq("root1"), eq("user1"), eq("tok"), eq("childOrg"), eq("child channel")))
                .thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.bulkUploadBySuperAdmin(file, "root1", "user1", "tok", "childOrg", "child%20channel");

        assertEquals(HttpStatus.OK, response.getStatusCode());
        verify(profileService).bulkUploadBySuperAdmin(any(), eq("root1"), eq("user1"), eq("tok"), eq("childOrg"), eq("child channel"));
    }

    @Test
    void profileUpdateV3_delegatesAndReturnsResponse() {
        SBApiResponse serviceResponse = okResponse();
        when(profileService.profileUpdateV3(anyMap(), eq("userTok"), eq("authTok"), eq("root1"))).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.profileUpdateV3("userTok", "authTok", "root1", emptyRequest());

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void profileUpdate_nonOkStatusIsPropagated() {
        SBApiResponse serviceResponse = new SBApiResponse();
        serviceResponse.setResponseCode(HttpStatus.BAD_REQUEST);
        when(profileService.profileUpdate(anyMap(), anyString(), anyString(), anyString())).thenReturn(serviceResponse);

        ResponseEntity<?> response = controller.profileUpdate("userTok", "authTok", "root1", emptyRequest());

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    }
}
