package org.sunbird.common.model;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SunbirdApiUserCourseTest {

    @Test
    void gettersAndSettersWorkAsExpected() {
        SunbirdApiUserCourse userCourse = new SunbirdApiUserCourse();

        long dateTime = 123456789L;
        Object lastReadContentStatus = "lastReadStatus";
        String enrolledDate = "2024-01-01";
        String contentId = "content1";
        String description = "description";
        String courseLogoUrl = "http://logo.url";
        String batchId = "batch1";
        Object content = "contentObj";
        Object contentStatus = "contentStatusObj";
        Object lastReadContentId = "lastReadContentId1";
        Object certstatus = "certStatusObj";
        String courseId = "course1";
        String collectionId = "collection1";
        String addedBy = "admin1";
        SunbirdApiBatch batch = new SunbirdApiBatch();
        String userId = "user1";
        List<Object> issuedCertificates = Arrays.asList("cert1", "cert2");
        Object completionPercentage = 75;

        userCourse.setDateTime(dateTime);
        userCourse.setLastReadContentStatus(lastReadContentStatus);
        userCourse.setEnrolledDate(enrolledDate);
        userCourse.setContentId(contentId);
        userCourse.setDescription(description);
        userCourse.setCourseLogoUrl(courseLogoUrl);
        userCourse.setBatchId(batchId);
        userCourse.setContent(content);
        userCourse.setContentStatus(contentStatus);
        userCourse.setLastReadContentId(lastReadContentId);
        userCourse.setCertstatus(certstatus);
        userCourse.setCourseId(courseId);
        userCourse.setCollectionId(collectionId);
        userCourse.setAddedBy(addedBy);
        userCourse.setBatch(batch);
        userCourse.setActive(true);
        userCourse.setUserId(userId);
        userCourse.setIssuedCertificates(issuedCertificates);
        userCourse.setCompletionPercentage(completionPercentage);

        assertEquals(dateTime, userCourse.getDateTime());
        assertEquals(lastReadContentStatus, userCourse.getLastReadContentStatus());
        assertEquals(enrolledDate, userCourse.getEnrolledDate());
        assertEquals(contentId, userCourse.getContentId());
        assertEquals(description, userCourse.getDescription());
        assertEquals(courseLogoUrl, userCourse.getCourseLogoUrl());
        assertEquals(batchId, userCourse.getBatchId());
        assertEquals(content, userCourse.getContent());
        assertEquals(contentStatus, userCourse.getContentStatus());
        assertEquals(lastReadContentId, userCourse.getLastReadContentId());
        assertEquals(certstatus, userCourse.getCertstatus());
        assertEquals(courseId, userCourse.getCourseId());
        assertEquals(collectionId, userCourse.getCollectionId());
        assertEquals(addedBy, userCourse.getAddedBy());
        assertEquals(batch, userCourse.getBatch());
        assertTrue(userCourse.isActive());
        assertEquals(userId, userCourse.getUserId());
        assertEquals(issuedCertificates, userCourse.getIssuedCertificates());
        assertEquals(completionPercentage, userCourse.getCompletionPercentage());
    }

    @Test
    void defaultValuesAreUnsetOnNewInstance() {
        SunbirdApiUserCourse userCourse = new SunbirdApiUserCourse();

        assertEquals(0L, userCourse.getDateTime());
        assertFalse(userCourse.isActive());
        assertEquals(null, userCourse.getUserId());
        assertEquals(null, userCourse.getCourseId());
        assertEquals(null, userCourse.getBatch());
        assertEquals(null, userCourse.getIssuedCertificates());
    }

    @Test
    void activeFlagCanBeToggledFalse() {
        SunbirdApiUserCourse userCourse = new SunbirdApiUserCourse();
        userCourse.setActive(false);
        assertFalse(userCourse.isActive());
    }
}
