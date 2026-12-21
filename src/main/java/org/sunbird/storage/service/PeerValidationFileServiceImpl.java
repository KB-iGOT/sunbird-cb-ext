package org.sunbird.storage.service;

import org.apache.commons.io.FilenameUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;
import org.sunbird.cloud.storage.BaseStorageService;
import org.sunbird.cloud.storage.factory.StorageConfig;
import org.sunbird.cloud.storage.factory.StorageServiceFactory;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.AccessTokenValidator;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.common.util.ProjectUtil;
import scala.Option;

import javax.annotation.PostConstruct;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.file.Files;

@Service
public class PeerValidationFileServiceImpl implements PeerValidationFileService {

    private Logger logger = LoggerFactory.getLogger(getClass().getName());
    private BaseStorageService storageService = null;

    private final CbExtServerProperties serverProperties;

    private final StorageService storageServiceImpl;

    private final AccessTokenValidator accessTokenValidator;

    public PeerValidationFileServiceImpl(CbExtServerProperties serverProperties,
                                          StorageService storageServiceImpl,
                                          AccessTokenValidator accessTokenValidator) {
        this.serverProperties = serverProperties;
        this.storageServiceImpl = storageServiceImpl;
        this.accessTokenValidator = accessTokenValidator;
    }

    @PostConstruct
    public void init() {
        if (storageService == null) {
            storageService = StorageServiceFactory.getStorageService(new StorageConfig(
                    serverProperties.getCloudStorageTypeName(), serverProperties.getCloudStorageKey(),
                    serverProperties.getCloudStorageSecret().replace("\\n", "\n"), Option.apply(serverProperties.getCloudStorageEndpoint()), Option.empty()));
        }
    }

    @Override
    public SBApiResponse uploadPeerValidationFile(MultipartFile mFile, String formId, String userToken) {

        SBApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_FILE_UPLOAD);
        File file = null;

        try {
            String userId = accessTokenValidator.fetchUserIdFromAccessToken(userToken);
            if (StringUtils.isEmpty(userId)) {
                logger.error("Failed to extract user ID from token");
                ProjectUtil.returnErrorMsg( "Invalid UserId in the request", HttpStatus.BAD_REQUEST, response, Constants.FAILED);
                return response;
            }

            SBApiResponse validation = validateFile(mFile, response);

            if (validation != null) {
                return validation;
            }

            String extension = FilenameUtils.getExtension(mFile.getOriginalFilename());

            String smartFileName =
                    formId + "_" + userId + "_" + System.currentTimeMillis() + "." + extension;

            file = new File(smartFileName);
            boolean created = file.createNewFile();
            if (!created) {
                logger.warn("Failed to create file: {}", file.getAbsolutePath());
            }

            try (FileOutputStream fos = new FileOutputStream(file)) {
                fos.write(mFile.getBytes());
            }

            String cloudFolderName =
                    serverProperties.getPeerValidationSubmissionFolder()
                            + Constants.SLASH
                            + formId
                            + Constants.SLASH
                            + userId;

            return storageServiceImpl.uploadFile(file, cloudFolderName, serverProperties.getCloudPublicContainerName());

        } catch (Exception e) {

            logger.error("Failed to upload peer validation file", e);

            if (response != null) {
                response.getParams().setStatus(Constants.FAILED);
                response.getParams().setErrmsg("Failed to upload file. Exception: " + e.getMessage());
                response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
            }

            return response;

        } finally {

            if (file != null && file.exists()) {
                try {
                    Files.delete(file.toPath());
                } catch (IOException e) {
                    logger.warn("Failed to delete file: {}", file.getAbsolutePath());
                }
            }
        }
    }

    private SBApiResponse validateFile(MultipartFile file, SBApiResponse response) {

        if (file == null || file.isEmpty()) {
            ProjectUtil.returnErrorMsg( "File cannot be empty", HttpStatus.BAD_REQUEST, response, String.valueOf(HttpStatus.BAD_REQUEST));
            return response;
        }

        String contentType = file.getContentType();
        long size = file.getSize();

        if (contentType == null) {
            ProjectUtil.returnErrorMsg( "Invalid file type", HttpStatus.BAD_REQUEST, response, String.valueOf(HttpStatus.BAD_REQUEST));
            return response;
        }

        if ("application/pdf".equalsIgnoreCase(contentType)) {

            if (size > serverProperties.getPeerValidationPdfMaxSize()) {
                ProjectUtil.returnErrorMsg( "PDF size should not exceed allowed limit", HttpStatus.BAD_REQUEST, response, String.valueOf(HttpStatus.BAD_REQUEST));
                return response;
            }

        } else if ("video/mp4".equalsIgnoreCase(contentType)) {

            if (size > serverProperties.getPeerValidationVideoMaxSize()) {
                ProjectUtil.returnErrorMsg( "Video size should not exceed allowed limit", HttpStatus.BAD_REQUEST, response, String.valueOf(HttpStatus.BAD_REQUEST));
                return response;
            }

        } else {
            ProjectUtil.returnErrorMsg( "Only PDF and MP4 files are allowed", HttpStatus.BAD_REQUEST, response, String.valueOf(HttpStatus.BAD_REQUEST));
            return response;
        }

        return null;
    }

}
