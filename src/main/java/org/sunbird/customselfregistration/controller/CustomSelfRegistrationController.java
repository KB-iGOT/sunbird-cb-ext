package org.sunbird.customselfregistration.controller;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.customselfregistration.service.CustomSelfRegistrationService;

import javax.validation.Valid;
import java.util.Map;

/**
 * @author mahesh.vakkund
 */
@RestController
public class CustomSelfRegistrationController {

    private final CustomSelfRegistrationService customSelfRegistrationService;

    public CustomSelfRegistrationController(CustomSelfRegistrationService customSelfRegistrationService) {
        this.customSelfRegistrationService = customSelfRegistrationService;
    }

    @PostMapping(value = "/getSelfRegistrationQRPdf", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<SBApiResponse> getBatchSessionQRPdf(@RequestHeader("x-authenticated-user-token") String authUserToken, @Valid @RequestBody Map<String, Object> requestBody) {
        return new ResponseEntity<>(customSelfRegistrationService.getSelfRegistrationQRAndLink(authUserToken,requestBody), HttpStatus.OK);
    }

    @PostMapping(value = "/listAllQRCodes", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<SBApiResponse> getAllRegistrationQRCodesList(@RequestHeader("x-authenticated-user-token") String authUserToken, @Valid @RequestBody Map<String, Object> requestBody) {
        return new ResponseEntity<>(customSelfRegistrationService.getAllRegistrationQRCodesList(authUserToken,requestBody), HttpStatus.OK);
    }

    @PostMapping(value = "/expiredQRCodes", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<SBApiResponse> expireRegistrationQRCodes(@Valid @RequestBody Map<String, Object> requestBody) {
        return new ResponseEntity<>(customSelfRegistrationService.expireRegistrationQRCodes(requestBody), HttpStatus.OK);
    }

    @PostMapping(value ="/upload/logo/gcpcontainer")
    public ResponseEntity<SBApiResponse> uploadImageToGCPContainer(@RequestParam(value = "file") MultipartFile multipartFile, @RequestHeader("x-authenticated-user-token") String authUserToken) {
        SBApiResponse uploadResponse = customSelfRegistrationService.uploadImageToGCPContainer(multipartFile, authUserToken);
        return new ResponseEntity<>(uploadResponse, uploadResponse.getResponseCode());
    }

    @PostMapping(value = "/isRegistrationQRActive", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<SBApiResponse> isRegistrationQRActive(@Valid @RequestBody Map<String, Object> requestBody) {
        return new ResponseEntity<>(customSelfRegistrationService.isRegistrationQRActive(requestBody), HttpStatus.OK);
    }

    @GetMapping(value = "/cronjob/expiredQRCodes", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<SBApiResponse> expireRegistrationQRCodesByCronJob() {
        return new ResponseEntity<>(customSelfRegistrationService.expireRegistrationQRCodesByCronJob(), HttpStatus.OK);
    }
}
