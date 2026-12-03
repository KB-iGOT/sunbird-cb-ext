package org.sunbird.ehrms.controller;

/**
 * @author Deepak kumar Thakur
 */

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.Constants;
import org.sunbird.ehrms.service.EhrmsService;


@RestController
@RequestMapping("/ehrms")
public class EhrmsController {
    private final EhrmsService ehrmsService;

    public EhrmsController(EhrmsService ehrmsService) {
        this.ehrmsService = ehrmsService;
    }

    @GetMapping("/details")
    public ResponseEntity <SBApiResponse> fetchEhrmsProfileDetail
            (@RequestHeader(Constants.X_AUTH_TOKEN) String authToken,
             @RequestHeader(Constants.X_AUTH_USER_ID) String userId) throws Exception {
        SBApiResponse response = ehrmsService.fetchEhrmsProfileDetail(userId, authToken);
        return new ResponseEntity<>(response, response.getResponseCode());
    }

}
