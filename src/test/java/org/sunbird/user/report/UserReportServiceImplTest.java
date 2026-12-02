package org.sunbird.user.report;

import org.apache.poi.ss.usermodel.Workbook;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockitoAnnotations;
import org.sunbird.common.model.SBApiResponse;

import java.io.File;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class UserReportServiceImplTest {

    private UserReportServiceImpl service;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        service = new UserReportServiceImpl();
        java.lang.reflect.Field field = UserReportServiceImpl.class.getDeclaredField("userStorePath");
        field.setAccessible(true);
        field.set(service, System.getProperty("java.io.tmpdir"));
    }

    @Test
    void generateUserEnrolmentReport_writesFileSuccessfully() throws Exception {
        List<String> fields = new ArrayList<>();
        fields.add("name");
        fields.add("email");

        Map<String, Map<String, String>> userEnrolmentMap = new HashMap<>();
        Map<String, String> row1 = new HashMap<>();
        row1.put("name", "John");
        row1.put("email", "john@example.com");
        userEnrolmentMap.put("user1", row1);

        SBApiResponse response = new SBApiResponse();

        // Pre-create candidate target files covering the next couple of seconds of
        // millisecond timestamps, so that whichever exact timestamp the service
        // computes already exists on disk. This deterministically exercises the
        // "file already exists" (!created) branch instead of relying on a timing race.
        preCreateCandidateFiles(System.getProperty("java.io.tmpdir"), "userEnrolmentReport-", 3000);

        service.generateUserEnrolmentReport(userEnrolmentMap, fields, response);

        assertNotNull(response.getResult().get("fileName"));
    }

    @Test
    void createReportWorkbook_returnsWorkbookWithHeaderRow() {
        List<String> fields = new ArrayList<>();
        fields.add("name");
        fields.add("email");

        Workbook wb = service.createReportWorkbook(fields);

        assertNotNull(wb);
        assertTrue(wb.getSheetAt(0).getRow(0) != null);
    }

    @Test
    void appendData_addsRowsToExistingWorkbook() {
        List<String> fields = new ArrayList<>();
        fields.add("name");
        Workbook wb = service.createReportWorkbook(fields);

        Map<String, Map<String, String>> userInfoMap = new HashMap<>();
        Map<String, String> row1 = new HashMap<>();
        row1.put("name", "Jane");
        userInfoMap.put("user2", row1);

        Workbook result = service.appendData(wb, fields, userInfoMap);

        assertNotNull(result);
    }

    @Test
    void completeReportWorkbook_writesFileSuccessfully() throws Exception {
        List<String> fields = new ArrayList<>();
        fields.add("name");

        SBApiResponse response = new SBApiResponse();
        Workbook wb = service.createReportWorkbook(fields);

        // Pre-create candidate target files so that whichever exact millisecond
        // timestamp the service computes already exists, deterministically
        // exercising the "file already exists" (!created) branch.
        preCreateCandidateFiles(System.getProperty("java.io.tmpdir"), "userReport-", 3000);

        service.completeReportWorkbook(wb, response);

        assertNotNull(response.getResult().get("fileName"));
    }

    private void preCreateCandidateFiles(String dir, String prefix, int windowMillis) throws Exception {
        String date = LocalDate.now().toString();
        long start = System.currentTimeMillis();
        for (long t = start - 5; t <= start + windowMillis; t++) {
            File candidate = new File(dir, prefix + date + t + ".xlsx");
            candidate.createNewFile();
            candidate.deleteOnExit();
        }
    }
}
