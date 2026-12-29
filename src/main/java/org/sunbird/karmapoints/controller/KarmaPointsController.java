package org.sunbird.karmapoints.controller;

import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.Constants;
import org.sunbird.karmapoints.model.ClaimKarmaPointsRequest;
import org.sunbird.karmapoints.model.KarmaPointsRequest;
import org.sunbird.karmapoints.service.KarmaPointsService;

import java.util.HashMap;
import java.util.Map;

@RestController
public class KarmaPointsController {
    @Autowired
    private KarmaPointsService karmaPointsService;

    @Autowired
    private AccessTokenValidator accessTokenValidator;

    @PostMapping("/v1/karmapoints/read")
    public ResponseEntity<Map<String, Object>> fetchKarmaPointsData(@RequestBody KarmaPointsRequest request,
                                                                    @RequestHeader("x-authenticated-user-orgid") String userOrgId,
                                                                    @RequestHeader("x-authenticated-userid") String userId) throws Exception {
        Map<String, Object> karmaPointsDataMap = karmaPointsService.fetchKarmaPointsData(userId, request);
        return new ResponseEntity<>(karmaPointsDataMap, HttpStatus.OK);
    }

    @PostMapping("/v1/user/course/karmapoints/read")
    public ResponseEntity<Map<String, Object>> readCourseKp(@RequestBody Map<String, Object> requestBody,
                                                            @RequestHeader("x-authenticated-userid") String userId) throws Exception {
        Map<String, Object> karmaPointsDataMap = karmaPointsService.fetchKarmaPointsUserCourse(userId, requestBody);
        return new ResponseEntity<>(karmaPointsDataMap, HttpStatus.OK);
    }

    @PostMapping("/v1/claimkarmapoints")
    public ResponseEntity<Map<String, Object>> claimACBPKarmaPoints(@RequestBody ClaimKarmaPointsRequest request) throws Exception {
        karmaPointsService.claimKarmaPoints(request);
        return new ResponseEntity<>(HttpStatus.OK);
    }

    @PostMapping("/v1/user/totalkarmapoints")
    public ResponseEntity<Map<String, Object>> totalKarmaPoints(
            @RequestHeader(value = Constants.X_AUTH_TOKEN, required = false) String authToken) {
        // Authenticate the caller: the user is taken from the verified token, not from a plain header
        String userId = accessTokenValidator.fetchUserIdFromAccessToken(authToken);
        if (StringUtils.isBlank(userId)) {
            Map<String, Object> error = new HashMap<>();
            error.put(Constants.ERROR_MESSAGE, Constants.ACCESS_TOKEN_VALIDATION_FAILED);
            return new ResponseEntity<>(error, HttpStatus.UNAUTHORIZED);
        }
        Map<String, Object> karmaPointsDataMap = karmaPointsService.userTotalKarmaPoints(userId);
        return new ResponseEntity<>(karmaPointsDataMap, HttpStatus.OK);
    }
}