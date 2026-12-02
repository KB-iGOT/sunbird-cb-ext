package org.sunbird.common.util;

import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.mock.web.MockMultipartFile;
import org.sunbird.common.exceptions.ProjectCommonException;
import org.sunbird.common.exceptions.ResponseCode;
import org.sunbird.common.model.SBApiResponse;

import java.io.ByteArrayOutputStream;
import java.text.SimpleDateFormat;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Date;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProjectUtilTest {

    // ---------- isStringNullOREmpty ----------

    @Test
    void isStringNullOREmptyReturnsTrueForNull() {
        assertTrue(ProjectUtil.isStringNullOREmpty(null));
    }

    @Test
    void isStringNullOREmptyReturnsTrueForBlank() {
        assertTrue(ProjectUtil.isStringNullOREmpty("   "));
    }

    @Test
    void isStringNullOREmptyReturnsFalseForNonEmpty() {
        assertFalse(ProjectUtil.isStringNullOREmpty("value"));
    }

    // ---------- exception factories ----------

    @Test
    void createServerErrorBuildsExceptionWithServerErrorCode() {
        ProjectCommonException ex = ProjectUtil.createServerError(ResponseCode.internalError);
        assertEquals(ResponseCode.SERVER_ERROR.getResponseCode(), ex.getResponseCode());
        assertEquals(ResponseCode.internalError.getErrorCode(), ex.getCode());
        assertEquals(ResponseCode.internalError.getErrorMessage(), ex.getMessage());
    }

    @Test
    void createClientExceptionBuildsExceptionWithClientErrorCode() {
        ProjectCommonException ex = ProjectUtil.createClientException(ResponseCode.internalError);
        assertEquals(ResponseCode.CLIENT_ERROR.getResponseCode(), ex.getResponseCode());
    }

    // ---------- default response / headers ----------

    @Test
    void createDefaultResponsePopulatesExpectedFields() {
        SBApiResponse response = ProjectUtil.createDefaultResponse("api.test");
        assertEquals("api.test", response.getId());
        assertEquals(Constants.API_VERSION_1, response.getVer());
        assertNotNull(response.getParams());
        assertEquals(Constants.SUCCESS, response.getParams().getStatus());
        assertEquals(HttpStatus.OK, response.getResponseCode());
        assertNotNull(response.getTs());
    }

    @Test
    void getDefaultHeadersContainsContentType() {
        Map<String, String> headers = ProjectUtil.getDefaultHeaders();
        assertEquals(Constants.APPLICATION_JSON, headers.get(Constants.CONTENT_TYPE));
    }

    @Test
    void getDefaultHeadrsContainsAuthToken() {
        Map<String, String> headers = ProjectUtil.getDefaultHeadrs("token-123");
        assertEquals(Constants.APPLICATION_JSON, headers.get(Constants.CONTENT_TYPE));
        assertEquals("token-123", headers.get(Constants.X_AUTH_TOKEN));
    }

    // ---------- convertSecondsToHrsAndMinutes ----------

    @Test
    void convertSecondsReturnsEmptyWhenAtOrBelowOneMinute() {
        assertEquals("", ProjectUtil.convertSecondsToHrsAndMinutes(60));
        assertEquals("", ProjectUtil.convertSecondsToHrsAndMinutes(10));
    }

    @Test
    void convertSecondsReturnsHoursAndMinutesWhenBothPresent() {
        assertEquals("01h 01m", ProjectUtil.convertSecondsToHrsAndMinutes(3661));
    }

    @Test
    void convertSecondsReturnsOnlyHoursWhenMinutesZero() {
        assertEquals("01h", ProjectUtil.convertSecondsToHrsAndMinutes(3600));
    }

    @Test
    void convertSecondsReturnsOnlyMinutesWhenHoursZero() {
        assertEquals("02m", ProjectUtil.convertSecondsToHrsAndMinutes(120));
    }

    // ---------- firstLetterCapitalWithSingleSpace ----------

    @Test
    void firstLetterCapitalCapitalizesEachWord() {
        assertEquals("Hello World", ProjectUtil.firstLetterCapitalWithSingleSpace("  hello   world  "));
    }

    // ---------- validateEmailPattern ----------

    @Test
    void validateEmailPatternReturnsTrueForValidEmail() {
        assertTrue(ProjectUtil.validateEmailPattern("user@example.com"));
    }

    @Test
    void validateEmailPatternReturnsFalseForInvalidEmail() {
        assertFalse(ProjectUtil.validateEmailPattern("not-an-email"));
    }

    // ---------- validateContactPattern ----------

    @Test
    void validateContactPatternReturnsTrueForTenDigits() {
        assertTrue(ProjectUtil.validateContactPattern("9876543210"));
    }

    @Test
    void validateContactPatternReturnsFalseForWrongLength() {
        assertFalse(ProjectUtil.validateContactPattern("12345"));
    }

    // ---------- validateFullName ----------

    @Test
    void validateFullNameReturnsTrueForValidName() {
        assertTrue(ProjectUtil.validateFullName("John O'Brien Smith"));
    }

    @Test
    void validateFullNameReturnsFalseForNameWithDigits() {
        assertFalse(ProjectUtil.validateFullName("John123"));
    }

    // ---------- validateTag (depends on application.properties regex) ----------

    @Test
    void validateTagReturnsTrueForAllValidTags() {
        assertTrue(ProjectUtil.validateTag(Arrays.asList("abc", "def ghi")));
    }

    @Test
    void validateTagReturnsFalseWhenAnyTagFailsRegex() {
        assertFalse(ProjectUtil.validateTag(Arrays.asList("abc", "def123")));
    }

    @Test
    void validateTagFallsBackToDefaultRegexWhenConfiguredRegexIsBlank() {
        String original = PropertiesCache.getInstance().getProperty(Constants.BULK_UPLOAD_VERIFICATION_REGEX);
        try {
            PropertiesCache.getInstance().saveConfigProperty(Constants.BULK_UPLOAD_VERIFICATION_REGEX, "");
            assertTrue(ProjectUtil.validateTag(Arrays.asList("abc", "def ghi")));
            assertFalse(ProjectUtil.validateTag(Arrays.asList("abc", "def123")));
        } finally {
            PropertiesCache.getInstance().saveConfigProperty(Constants.BULK_UPLOAD_VERIFICATION_REGEX, original);
        }
    }

    // ---------- validateExternalSystemId ----------

    @Test
    void validateExternalSystemIdReturnsTrueForValidId() {
        assertTrue(ProjectUtil.validateExternalSystemId("abc-123"));
    }

    @Test
    void validateExternalSystemIdReturnsFalseForTooLongId() {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 40; i++) {
            sb.append("a");
        }
        assertFalse(ProjectUtil.validateExternalSystemId(sb.toString()));
    }

    // ---------- validateExternalSystem ----------

    @Test
    void validateExternalSystemReturnsTrueForAlphaValue() {
        assertTrue(ProjectUtil.validateExternalSystem("My System"));
    }

    @Test
    void validateExternalSystemReturnsFalseForPurelyNumeric() {
        assertFalse(ProjectUtil.validateExternalSystem("12345"));
    }

    // ---------- updateErrorDetails ----------

    @Test
    void updateErrorDetailsSetsFailedStatusAndMessage() {
        SBApiResponse response = new SBApiResponse();
        ProjectUtil.updateErrorDetails(response, "boom", HttpStatus.BAD_REQUEST);
        assertEquals(Constants.FAILED, response.getParams().getStatus());
        assertEquals("boom", response.getParams().getErrmsg());
        assertEquals(HttpStatus.BAD_REQUEST, response.getResponseCode());
    }

    // ---------- date helpers ----------

    @Test
    void getDateFormatterIsLenientFalse() {
        SimpleDateFormat sdf = ProjectUtil.getDateFormatter();
        assertNotNull(sdf);
        assertFalse(sdf.isLenient());
    }

    @Test
    void getFormattedDateReturnsNonNullValue() {
        assertNotNull(ProjectUtil.getFormattedDate());
    }

    @Test
    void decodeUrlDecodesEncodedString() {
        assertEquals("a b", ProjectUtil.decodeUrl("a%20b"));
    }

    @Test
    void validateDateReturnsTrueForRecentPastDate() {
        Calendar calendar = Calendar.getInstance();
        calendar.add(Calendar.YEAR, -1);
        SimpleDateFormat sdf = new SimpleDateFormat("dd-MM-yyyy");
        String dateString = sdf.format(calendar.getTime());
        assertTrue(ProjectUtil.validateDate(dateString));
    }

    @Test
    void validateDateReturnsFalseForTooOldDate() {
        assertFalse(ProjectUtil.validateDate("01-01-1900"));
    }

    @Test
    void validateDateReturnsFalseForFutureDate() {
        Calendar calendar = Calendar.getInstance();
        calendar.add(Calendar.YEAR, 1);
        SimpleDateFormat sdf = new SimpleDateFormat("dd-MM-yyyy");
        String dateString = sdf.format(calendar.getTime());
        assertFalse(ProjectUtil.validateDate(dateString));
    }

    @Test
    void validateDateReturnsFalseForUnparsableString() {
        assertFalse(ProjectUtil.validateDate("not-a-date"));
    }

    // ---------- misc regex validators ----------

    @Test
    void validateEmployeeIdValidatesAlphanumeric() {
        assertTrue(ProjectUtil.validateEmployeeId("EMP123"));
        assertFalse(ProjectUtil.validateEmployeeId("EMP-123"));
    }

    @Test
    void validateRegexPatternWithNoSpecialCharacterValidatesInput() {
        assertTrue(ProjectUtil.validateRegexPatternWithNoSpecialCharacter("abc 123 (x)"));
        assertFalse(ProjectUtil.validateRegexPatternWithNoSpecialCharacter("abc#123"));
    }

    @Test
    void validateRegexPatternWithSpecialCharacterUsesSuppliedRegex() {
        assertTrue(ProjectUtil.validateRegexPatternWithSpecialCharacter("abc#123", "^[a-z#0-9]+$"));
        assertFalse(ProjectUtil.validateRegexPatternWithSpecialCharacter("ABC", "^[a-z]+$"));
    }

    @Test
    void validatePinCodeValidatesSixDigits() {
        assertTrue(ProjectUtil.validatePinCode("560001"));
        assertFalse(ProjectUtil.validatePinCode("5600"));
    }

    @Test
    void validatesNewLineDetectsEmbeddedNewline() {
        assertTrue(ProjectUtil.validatesNewLine("line1\nline2"));
        assertFalse(ProjectUtil.validatesNewLine("line1 line2"));
    }

    // ---------- returnErrorMsg ----------

    @Test
    void returnErrorMsgPopulatesResponseAndResult() {
        SBApiResponse response = new SBApiResponse();
        SBApiResponse result = ProjectUtil.returnErrorMsg("bad input", HttpStatus.BAD_REQUEST, response, Constants.FAILED);
        assertEquals(Constants.FAILED, result.getParams().getStatus());
        assertEquals("bad input", result.getParams().getErrmsg());
        assertEquals(HttpStatus.BAD_REQUEST, result.getResponseCode());
        assertEquals("bad input", result.getResult().get("message"));
    }

    // ---------- ESIndexType enum ----------

    @Test
    void esIndexTypeExposesIndexNames() {
        assertEquals("sunbird_es", ProjectUtil.ESIndexType.SUNBIRD_ES.getIndexName());
        assertEquals("user_es", ProjectUtil.ESIndexType.USER_ES.getIndexName());
        assertEquals("igot_es", ProjectUtil.ESIndexType.IGOT_ES.getIndexName());
        assertEquals(3, ProjectUtil.ESIndexType.values().length);
    }

    @Test
    void methodEnumHasExpectedConstants() {
        assertEquals(5, ProjectUtil.Method.values().length);
        assertEquals(ProjectUtil.Method.GET, ProjectUtil.Method.valueOf("GET"));
    }

    // ---------- hasValidRowCountInXLSFile ----------

    private byte[] buildXlsx(int dataRowCount) throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            Row header = sheet.createRow(0);
            header.createCell(0).setCellValue("Header");
            for (int i = 1; i <= dataRowCount; i++) {
                Row row = sheet.createRow(i);
                row.createCell(0).setCellValue("value" + i);
            }
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            workbook.write(bos);
            return bos.toByteArray();
        }
    }

    @Test
    void hasValidRowCountReturnsTrueWhenWithinLimit() throws Exception {
        byte[] content = buildXlsx(3);
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx",
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", content);
        assertTrue(ProjectUtil.hasValidRowCountInXLSFile(file, 5));
    }

    @Test
    void hasValidRowCountReturnsFalseWhenExceedingLimit() throws Exception {
        byte[] content = buildXlsx(10);
        MockMultipartFile file = new MockMultipartFile("file", "data.xlsx",
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", content);
        assertFalse(ProjectUtil.hasValidRowCountInXLSFile(file, 3));
    }

    @Test
    void hasValidRowCountSkipsBlankFirstColumnRows() throws Exception {
        try (XSSFWorkbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("Sheet1");
            sheet.createRow(0).createCell(0).setCellValue("Header");
            Row blankRow = sheet.createRow(1);
            blankRow.createCell(0).setCellValue("");
            Row dataRow = sheet.createRow(2);
            dataRow.createCell(0).setCellValue("value");
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            workbook.write(bos);
            MockMultipartFile file = new MockMultipartFile("file", "data.xlsx",
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", bos.toByteArray());
            assertTrue(ProjectUtil.hasValidRowCountInXLSFile(file, 5));
        }
    }

    @Test
    void hasValidRowCountThrowsRuntimeExceptionForInvalidFile() {
        MockMultipartFile file = new MockMultipartFile("file", "bad.xlsx", "application/octet-stream",
                "not a real workbook".getBytes());
        assertThrows(RuntimeException.class, () -> ProjectUtil.hasValidRowCountInXLSFile(file, 5));
    }
}
