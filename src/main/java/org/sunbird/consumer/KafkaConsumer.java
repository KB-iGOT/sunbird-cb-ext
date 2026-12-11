package org.sunbird.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.*;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.util.CollectionUtils;
import org.springframework.web.client.RestTemplate;
import org.sunbird.cassandra.utils.CassandraOperation;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.common.util.CbExtServerProperties;
import org.sunbird.common.util.Constants;
import org.sunbird.consumer.security.EncryptionService;
import org.sunbird.core.exception.ApplicationLogicError;
import org.sunbird.storage.service.StorageService;

import java.io.*;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

@Component
public class KafkaConsumer {
    private Logger logger = LoggerFactory.getLogger(getClass().getName());

    private final CassandraOperation cassandraOperation;
    private final ObjectMapper mapper;
    private final RestTemplate restTemplate;
    private final StorageService storageService;
    private final CbExtServerProperties serverProperties;
    private final EncryptionService encryptionService;
    private final KafkaProducer kafkaProducer;

public KafkaConsumer(
        CassandraOperation cassandraOperation,
        ObjectMapper mapper,
        RestTemplate restTemplate,
        StorageService storageService,
        CbExtServerProperties serverProperties,
        EncryptionService encryptionService,
        KafkaProducer kafkaProducer) {

    this.cassandraOperation = cassandraOperation;
    this.mapper = mapper;
    this.restTemplate = restTemplate;
    this.storageService = storageService;
    this.serverProperties = serverProperties;
    this.encryptionService = encryptionService;
    this.kafkaProducer = kafkaProducer;
}

    @KafkaListener(topics = "${spring.kafka.public.assessment.topic.name}", groupId = "${spring.kafka.public.assessment.consumer.group.id}")
    public void publicAssessmentCertificateEmailNotification(ConsumerRecord<String, String> data) throws IOException {
        try {
            logger.info("KafkaConsumer::publicAssessmentCertificateEmailNotification:topic name: {} and recievedData: {}", data.topic(), data.value());
            if (StringUtils.isNoneBlank(data.value())) {
                CompletableFuture.runAsync(() -> {
                    initiatePublicAssessmentCertificateEmailNotification(data.value());
                });
            } else {
                logger.error("Error in publicAssessmentCertificateEmailNotification: Invalid Kafka Msg");
            }
        } catch (Exception e) {
            logger.error("Error while processing the kafka event : {}", data);
        }
    }

    private void initiatePublicAssessmentCertificateEmailNotification(String data) {
        try {
            Map<String, Object> userCourseEnrollMap = mapper.readValue(data, HashMap.class);
            String email = userCourseEnrollMap.get(Constants.PUBLIC_USER_ID).toString();
            String encryptedEmail = encryptionService.encryptData(email);
            Map<String, Object> propertyMap = new HashMap<>();
            propertyMap.put(Constants.PUBLIC_USER_ID, encryptedEmail);
            propertyMap.put(Constants.PUBLIC_CONTEXT_ID, userCourseEnrollMap.get(Constants.COURSE_ID_LOWER));
            propertyMap.put(Constants.PUBLIC_ASSESSMENT_ID, userCourseEnrollMap.get(Constants.PUBLIC_ASSESSMENT_ID));
            List<Map<String, Object>> listOfMasterData = cassandraOperation.getRecordsByPropertiesWithoutFiltering(Constants.KEYSPACE_SUNBIRD, serverProperties.getPublicUserAssessmentTableName(), propertyMap, null, 1);
            if (!CollectionUtils.isEmpty(listOfMasterData)) {
                Map<String, Object> dbData = listOfMasterData.get(0);
                JsonNode jsonNode = mapper.convertValue(dbData, JsonNode.class);
                String certificateId = "";
                JsonNode issuedCertificates = jsonNode.path("issuedCertificates");
                if (issuedCertificates.isArray() && issuedCertificates.size() > 0) {
                    JsonNode firstCertificate = issuedCertificates.get(0).path(Constants.IDENTIFIER);
                    if (!firstCertificate.isMissingNode() && !firstCertificate.isNull()) {
                        certificateId = firstCertificate.asText();
                        logger.info("Certificate id of the user: {}", certificateId);
                    }
                }
                String certPublicUrl = (String) dbData.get(Constants.CERT_PUBLICURL);
                if (StringUtils.isBlank(certPublicUrl)) {
                    if (StringUtils.isNotBlank(certificateId)) {
                        propertyMap.put(Constants.START_TIME, dbData.get(Constants.START_TIME));
                        String certLink = publicUserCertificateDownload(certificateId);
                        Map<String, Object> updatedMap = new HashMap<>();
                        updatedMap.put(Constants.CERT_PUBLICURL, certLink);
                        cassandraOperation.updateRecord(Constants.KEYSPACE_SUNBIRD, serverProperties.getPublicUserAssessmentTableName(), updatedMap, propertyMap);
                        Map<String, Object> notificationInput = new HashMap<>();
                        notificationInput.put(Constants.PUBLIC_USER_ID, email);
                        notificationInput.put(Constants.PUBLIC_CONTEXT_ID, userCourseEnrollMap.get(Constants.COURSE_ID_LOWER));
                        notificationInput.put(Constants.PUBLIC_ASSESSMENT_ID, userCourseEnrollMap.get(Constants.PUBLIC_ASSESSMENT_ID));
                        kafkaProducer.push(serverProperties.getSpringKafkaPublicAssessmentNotificationTopicName(), notificationInput);
                    } else {
                        logger.error("The certificateId is not present for kafka event : {}", data);
                    }
                } else {
                    logger.error("The certPublicUrl is already present for kafka event : {}", data);
                }
            }
        } catch (Exception e) {
            logger.error("Error while processing the kafka event : {}", data);
        }
    }

    private String publicUserCertificateDownload(String certificateid) {
        logger.info("KafkaConsumer :: publicUserCertificateDownload");
        File mFile = null;
        try {
            String data = callCertRegistryApi(certificateid);
            String outputPath = "/tmp/" + certificateid + "_certificate.pdf";
            generatePdfFromSvg(data, "pdf", outputPath);
            mFile = new File(outputPath);
            if (mFile != null && mFile.exists()) {
                logger.info("File name uploading into bucket {}", mFile.getAbsolutePath());
                SBApiResponse response = storageService.uploadFile(
                        mFile,
                        serverProperties.getPublicAssessmentCloudCertificateFolderName(),
                        serverProperties.getCloudProfileImageContainerName()
                );
                return response.getResult().get(Constants.URL).toString();
            } else {
                logger.error("File Not found");
                throw new RuntimeException("File Not found");
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        } finally {
            if (mFile != null) {
                try {
                    Files.delete(mFile.toPath());
                } catch (IOException e) {
                    logger.warn("Failed to delete file: {}", mFile.getAbsolutePath());
                }
            }
        }
    }

    public static String cleanInvalidStyles(String svgContent) {
        // Replace 'display: inline-block;' with 'display: inline;' or 'display: block;'
        return svgContent.replaceAll("display:\\s*inline-block;", "display: inline;"); // or "display: block;"
    }

    public static String removeImageTags(String svgContent) {
        // Regular expression to match <image> elements in the SVG
        return svgContent.replaceAll("<image [^>]*>", "");
    }

    private String callCertRegistryApi(String certificateid) {
        logger.info("StorageServiceImpl :: callCertRegistryApi");
        try {
            String url = serverProperties.getCertRegistryServiceBaseUrl() + serverProperties.getCertRegistryCertificateDownloadUrl() + certificateid;
            HttpHeaders headers = new HttpHeaders();
            HttpEntity<String> entity = new HttpEntity<>(headers);
            ResponseEntity<JsonNode> response = restTemplate.exchange(
                    url,
                    HttpMethod.GET,
                    entity,
                    JsonNode.class
            );
            if (response.getStatusCode().is2xxSuccessful()) {
                JsonNode body = response.getBody();
                if (body == null) {
                    throw new ApplicationLogicError("Failed to retrieve externalId. Response body is null.");
                }
                return body.path("result").get("printUri").asText();
            } else {
                throw new RuntimeException("Failed to retrieve externalId. Status code: " + response.getStatusCodeValue());
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public void generatePdfFromSvg(String svgContent, String outputFormat, String outputPath) throws IOException {
        try {
            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_JSON);

            Map<String, Object> request = new HashMap<>();
            request.put("inputFormat", "svg");
            request.put("outputFormat", outputFormat);
            request.put("printUri", svgContent);

            HttpEntity<Object> entity = new HttpEntity<>(request, headers);
            ResponseEntity<byte[]> responseEntity = restTemplate.exchange(
                    serverProperties.getPdfGeneratorServiceBaseUrl() + serverProperties.getPdfGeneratorSvgToPdfUrl(),
                    HttpMethod.POST,
                    entity,
                    byte[].class);

            if (responseEntity.getStatusCode() == HttpStatus.OK) {
                try (FileOutputStream fos = new FileOutputStream(outputPath, true)) {
                    // 'true' in FileOutputStream constructor allows appending to the file
                    fos.write(Objects.requireNonNull(responseEntity.getBody()));
                    logger.info("Bytes successfully added to the file.");
                }
            } else {
                logger.error("Issue while get the data and response is: {}", responseEntity);
            }
        } catch (Exception e) {
            logger.error("Issue while get the data from pdf generator repo", e);
        }
    }
}
