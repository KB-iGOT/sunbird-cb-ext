package org.sunbird.storage.controller;

import java.io.File;
import java.io.IOException;
import java.util.Map;

import org.apache.commons.lang.StringUtils;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.storage.service.StorageService;

import com.fasterxml.jackson.core.JsonProcessingException;

import javax.validation.Valid;

@RestController
@RequestMapping("/storage")
public class StorageController {

	StorageService storageService;

	CbExtServerProperties serverConfig;

	public StorageController(StorageService storageService, CbExtServerProperties serverConfig) {
		this.storageService = storageService;
		this.serverConfig = serverConfig;
	}

	@PostMapping("/upload")
	public ResponseEntity<?> upload(@RequestParam(value = "file", required = true) MultipartFile multipartFile)
			throws IOException {
		SBApiResponse uploadResponse = storageService.uploadFile(multipartFile, serverConfig.getCloudContainerName());
		return new ResponseEntity<>(uploadResponse, uploadResponse.getResponseCode());
	}

	@DeleteMapping("/delete")
	public ResponseEntity<?> deleteCloudFile(@RequestParam(value = "fileName", required = true) String fileName)
			throws JsonProcessingException {
		SBApiResponse deleteResponse = storageService.deleteFile(fileName, serverConfig.getCloudContainerName());
		return new ResponseEntity<>(deleteResponse, deleteResponse.getResponseCode());
	}

	@GetMapping("/v1/report/{reportType}/{date}/{orgId}/{fileName}")
	public ResponseEntity<?> downloadFile(@PathVariable("reportType") String reportType,
										  @PathVariable("date") String date,
										  @PathVariable("orgId") String orgId,
										  @RequestHeader(Constants.X_AUTH_TOKEN) String userToken,
										  @PathVariable("fileName") String fileName) {
		return storageService.downloadFile(reportType, date, orgId, fileName, userToken);
	}

	@GetMapping("/v1/reportInfo/{orgId}")
	public ResponseEntity<?> getFileInfo(@PathVariable("orgId") String orgId) {
		return storageService.getFileInfo(orgId);
	}

	@PostMapping("/profilePhotoUpload/{cloudFolderName}")
	public ResponseEntity<?> profileUpload(@PathVariable("cloudFolderName") String cloudFolderName,@RequestParam(value = "file", required = true) MultipartFile multipartFile)
			throws IOException {
		SBApiResponse uploadResponse = null;
		if (StringUtils.isNotBlank(cloudFolderName) && Constants.USER_ACHIEVEMENT_CLOUD_FOLDER_NAME.equalsIgnoreCase(cloudFolderName)) {
			uploadResponse = storageService.uploadUserAchievement(multipartFile, cloudFolderName, serverConfig.getCloudProfileImageContainerName());
		} else {
			uploadResponse = storageService.uploadProfilePhoto(multipartFile, cloudFolderName, serverConfig.getCloudProfileImageContainerName());
		}
		return new ResponseEntity<>(uploadResponse, uploadResponse.getResponseCode());
	}

	@GetMapping("/v1/spvReport/{reportType}/{date}/{fileName}")
	public ResponseEntity<?> downloadFileSPV(@PathVariable("reportType") String reportType,
										  @PathVariable("date") String date,
										  @RequestHeader(Constants.X_AUTH_TOKEN) String userToken,
										  @PathVariable("fileName") String fileName) {
		return storageService.downloadFile(reportType, date, fileName, userToken);
	}

	@GetMapping("/v1/spvReportInfo/{date}")
	public ResponseEntity<?> getFileInfoSPV(@RequestHeader(Constants.X_AUTH_TOKEN) String userToken,
											@PathVariable("date") String date) {
		return storageService.getFileInfoSpv(userToken, date);
	}

	@PostMapping("/orgStoreUpload")
	public ResponseEntity<?> orgStoreUpload(@RequestHeader(Constants.X_AUTH_TOKEN) String userToken
											,@RequestParam(value = "file", required = true) MultipartFile multipartFile)
			throws IOException {
		SBApiResponse uploadResponse = storageService.uploadFileForOrg(multipartFile, userToken);
		return new ResponseEntity<>(uploadResponse, uploadResponse.getResponseCode());
	}

	@PostMapping("/v1/uploadCiosIcon")
	public ResponseEntity<?> ciosContentIconUpload(@RequestParam(value = "file", required = true) MultipartFile multipartFile)
			throws IOException {
		SBApiResponse uploadResponse = storageService.ciosContentIconUpload(multipartFile, serverConfig.getCloudProfileImageContainerName(), serverConfig.getCiosCloudIconFolderName());
		return new ResponseEntity<>(uploadResponse, uploadResponse.getResponseCode());
	}

	@PostMapping("/v1/uploadCiosContract")
	public ResponseEntity<?> ciosContentContractUpload(@RequestParam(value = "file", required = true) MultipartFile multipartFile)
	{
		SBApiResponse uploadResponse = storageService.ciosContentContractUpload(multipartFile, serverConfig.getCiosCloudContainerName(), serverConfig.getCiosCloudFolderName());
		return new ResponseEntity<>(uploadResponse, uploadResponse.getResponseCode());
	}

	@GetMapping("/v1/downloadCiosContract/{fileName}")
	public ResponseEntity<?> downloadCiosContractFile(@PathVariable("fileName") String fileName) {
		return storageService.downloadCiosContractFile(fileName);
	}

	@PostMapping("/v1/uploadCiosLogsFile")
	public ResponseEntity<?> uploadCiosLogsFile(@RequestParam String logFilePath) {
		String fileName = new File(logFilePath).getName();
		SBApiResponse uploadResponse = storageService.uploadCiosLogsFile(logFilePath, fileName, serverConfig.getCiosCloudContainerName(), serverConfig.getCiosFileLogsCloudFolderName());
		return new ResponseEntity<>(uploadResponse, uploadResponse.getResponseCode());
	}

	@GetMapping("/v1/downloadCiosLogs/{fileName}")
	public ResponseEntity<?> downloadCiosLogsFile(@PathVariable("fileName") String fileName) {
		return storageService.downloadCiosLogsFile(fileName);
	}

	@PostMapping("/v1/upload/image/gcpcontainer")
	public ResponseEntity<SBApiResponse> uploadImageToGCPContainer(@RequestParam(value = "file", required = true) MultipartFile multipartFile,@Valid @RequestBody Map<String, Object> requestBody,@RequestHeader("x-authenticated-user-token") String authUserToken) {
		SBApiResponse uploadResponse = storageService.uploadImageToGCPContainer(multipartFile, requestBody,authUserToken);
		return new ResponseEntity<>(uploadResponse, uploadResponse.getResponseCode());
	}

    @PostMapping("/v1/bp/assignment/answer/{contentId}/{batchId}/{formId}")
    public ResponseEntity<SBApiResponse> uploadAssignmentFile(
            @RequestParam(value = Constants.FILE, required = true) MultipartFile multipartFile,
            @PathVariable(value = Constants.CONTENT_ID_KEY, required = true) String contentId,
            @PathVariable(value = Constants.BATCH_ID, required = true) String batchId,
            @PathVariable(value = Constants.FORM_ID, required = true) String formId) {
        SBApiResponse uploadResponse = storageService.uploadAssignmentAnsFile(multipartFile, contentId, batchId, formId);
        return new ResponseEntity<>(uploadResponse, uploadResponse.getResponseCode());
    }

    @GetMapping("/v1/bp/assignment/answer/read/file")
    public ResponseEntity<?> readAssignmentAnswerFile(
            @RequestParam(value = "contentId", required = true) String contentId,
            @RequestParam(value = "batchId", required = true) String batchId,
            @RequestParam(value = "formId", required = true) String formId,
            @RequestParam(value = "fileName", required = true) String fileName,
            @RequestHeader(Constants.X_AUTH_TOKEN) String userToken){
        return storageService.readAssignmentAnsFile(contentId, batchId, formId, fileName, userToken);
    }

    @GetMapping("/v1/report/form/{reportType}/{date}/{formId}/{fileName}")
    public ResponseEntity<?> downloadFormReport(
            @PathVariable("reportType") String reportType,
            @PathVariable("date") String date,
            @PathVariable("formId") String formId,
            @PathVariable("fileName") String fileName,
            @RequestHeader(Constants.X_AUTH_TOKEN) String userToken) {

        return storageService.downloadFormReport(
                reportType, date, formId, fileName, userToken);
    }

	@PostMapping("/v1/peervalidation/report/download")
	public ResponseEntity<?> downloadFileForMdoAdmin(
			@RequestBody Map<String, Object> requestBody,
			@RequestHeader(Constants.X_AUTH_TOKEN) String userToken) {
		return storageService.peerValidationReportDownload(requestBody, userToken);
	}
}
