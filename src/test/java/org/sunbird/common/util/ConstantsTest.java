package org.sunbird.common.util;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Constants is a pure constant-holder class: almost all of its 1500+ fields are
 * compile-time String/primitive literals that javac inlines at call sites and which
 * never appear in this class's own <clinit>. The handful of fields built from
 * Arrays.asList(...)/Collections.unmodifiableList(...)/a byte[] literal are the only
 * ones that actually execute code when the class is initialized - this test exercises
 * each of them so the static initializer block is fully covered.
 */
class ConstantsTest {

    @Test
    void minimulFieldsIsPopulatedAndUnmodifiable() {
        assertNotNull(Constants.MINIMUL_FIELDS);
        assertTrue(Constants.MINIMUL_FIELDS.contains(Constants.IDENTIFIER));
        assertTrue(Constants.MINIMUL_FIELDS.contains("duration"));
        assertTrue(Constants.MINIMUL_FIELDS.contains(Constants.STATUS));
        assertThrowsUnsupported(() -> Constants.MINIMUL_FIELDS.add("x"));
    }

    @Test
    void propsIsPopulatedAndUnmodifiable() {
        assertNotNull(Constants.PROPS);
        assertEquals(1, Constants.PROPS.size());
        assertTrue(Constants.PROPS.contains("WAT"));
        assertThrowsUnsupported(() -> Constants.PROPS.add("x"));
    }

    @Test
    void courseReminderEmailFieldsIsPopulated() {
        assertNotNull(Constants.COURSE_REMINDER_EMAIL_FIELDS);
        assertEquals(5, Constants.COURSE_REMINDER_EMAIL_FIELDS.size());
        assertTrue(Constants.COURSE_REMINDER_EMAIL_FIELDS.contains(Constants.BATCH_ID_COLUMN));
    }

    @Test
    void cipherKeyIsPopulated() {
        assertNotNull(Constants.CIPHER_KEY);
        assertEquals(16, Constants.CIPHER_KEY.length);
        assertEquals('T', Constants.CIPHER_KEY[0]);
    }

    @Test
    void decryptedFieldsIsPopulated() {
        assertNotNull(Constants.DECRYPTED_FIELDS);
        assertEquals(2, Constants.DECRYPTED_FIELDS.size());
        assertTrue(Constants.DECRYPTED_FIELDS.contains(Constants.PHONE));
        assertTrue(Constants.DECRYPTED_FIELDS.contains(Constants.EMAIL));
    }

    @Test
    void enrolmentReportFieldsArePopulated() {
        assertNotNull(Constants.USER_ENROLMENT_REPORT_FIELDS);
        assertEquals(6, Constants.USER_ENROLMENT_REPORT_FIELDS.size());

        assertNotNull(Constants.COURSE_ENROLMENT_REPORT_FIELDS);
        assertEquals(4, Constants.COURSE_ENROLMENT_REPORT_FIELDS.size());

        assertNotNull(Constants.USER_ENROLMENT_COMMON_FIELDS);
        assertEquals(2, Constants.USER_ENROLMENT_COMMON_FIELDS.size());
        assertTrue(Constants.USER_ENROLMENT_COMMON_FIELDS.contains(Constants.STATUS));
    }

    @Test
    void bpReportRequesterRolesIsPopulated() {
        assertNotNull(Constants.BP_REPORT_REQUESTER_ROLES);
        assertEquals(3, Constants.BP_REPORT_REQUESTER_ROLES.size());
        assertTrue(Constants.BP_REPORT_REQUESTER_ROLES.contains(Constants.MDO_ADMIN));
    }

    private interface ThrowingRunnable {
        void run();
    }

    private static void assertThrowsUnsupported(ThrowingRunnable runnable) {
        boolean threw = false;
        try {
            runnable.run();
        } catch (UnsupportedOperationException e) {
            threw = true;
        }
        assertFalse(!threw, "Expected UnsupportedOperationException");
    }
}
