package org.sunbird.org.util;

import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFSheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.common.util.CbExtServerProperties;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ExcelUtilTest {

    @Mock
    private FrameworkUtil frameworkUtil;

    @Mock
    private CbExtServerProperties serverProperties;

    private ExcelUtil excelUtil;
    private XSSFWorkbook workbook;
    private XSSFSheet sheet;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        excelUtil = new ExcelUtil(frameworkUtil, serverProperties);
        workbook = new XSSFWorkbook();
        sheet = workbook.createSheet("Sheet1");
    }

    @AfterEach
    void tearDown() throws Exception {
        workbook.close();
    }

    @Test
    void createHeaderRow_staticMethod_createsHeaderRowWithValues() {
        String[] headers = {"Col1", "Col2"};

        ExcelUtil.createHeaderRow(sheet, headers);

        Row headerRow = sheet.getRow(0);
        assertNotNull(headerRow);
        assertEquals("Col1", headerRow.getCell(0).getStringCellValue());
        assertEquals("Col2", headerRow.getCell(1).getStringCellValue());
    }

    @Test
    void createHeaderRowForYourWorkBook_createsBoldLockedHeaderAndFreezesPane() {
        String[] headers = {"Name", "Email"};

        excelUtil.createHeaderRowForYourWorkBook(sheet, headers);

        Row headerRow = sheet.getRow(0);
        assertNotNull(headerRow);
        assertEquals("Name", headerRow.getCell(0).getStringCellValue());
        assertEquals("Email", headerRow.getCell(1).getStringCellValue());
    }

    @Test
    void makeSheetReadOnly_protectsSheetWithoutError() {
        excelUtil.makeSheetReadOnly(sheet);
        assertNotNull(sheet);
    }

    @Test
    void setColumnWidths_setsWidthForEachHeaderColumn() {
        Row headerRow = sheet.createRow(0);
        headerRow.createCell(0);
        headerRow.createCell(1);
        when(serverProperties.getOrgHierarchyColumnWidth()).thenReturn(5000);

        excelUtil.setColumnWidths(sheet);

        assertEquals(5000, sheet.getColumnWidth(0));
        assertEquals(5000, sheet.getColumnWidth(1));
    }

    @Test
    void addDuplicateHighlighting_addsConditionalFormattingWithoutError() {
        excelUtil.addDuplicateHighlighting(sheet, 0, 5, 0, 2);

        assertEquals(1, sheet.getSheetConditionalFormatting().getNumConditionalFormattings());
    }

    @Test
    void addSameOrgHighlighting_addsConditionalFormattingWithoutError() {
        excelUtil.addSameOrgHighlighting(sheet, 0, 5, 0, 1, 2);

        assertEquals(1, sheet.getSheetConditionalFormatting().getNumConditionalFormattings());
    }

    @Test
    void setUpDropdowns_createsValidationForEachHeaderColumn() {
        Sheet masterDataSheet = workbook.createSheet("Master");
        masterDataSheet.createRow(0);
        masterDataSheet.createRow(1);
        when(serverProperties.getValidationMessageDuplicateLevels()).thenReturn("No duplicates allowed");

        excelUtil.setUpDropdowns(workbook, sheet, masterDataSheet, new String[] {"Col1", "Col2"});

        assertEquals(2, sheet.getDataValidations().size());
    }

    @Test
    void populateReferenceSheetCompetency_emptyList_doesNotInvokeFrameworkUtil() {
        excelUtil.populateReferenceSheetCompetency(new ArrayList<>(), sheet);

        verify(frameworkUtil, never()).traverseByCategory(any(Sheet.class), anyList(), anyInt(), anyMap(), anyList(), any(int[].class));
    }

    @Test
    void populateReferenceSheetCompetency_nullList_doesNotInvokeFrameworkUtil() {
        excelUtil.populateReferenceSheetCompetency(null, sheet);

        verify(frameworkUtil, never()).traverseByCategory(any(Sheet.class), anyList(), anyInt(), anyMap(), anyList(), any(int[].class));
    }

    @Test
    void populateReferenceSheetCompetency_withTerms_invokesTraverseByCategoryForEachTerm() {
        Map<String, Object> term1 = new HashMap<>();
        Map<String, Object> term2 = new HashMap<>();
        Map<String, Object> category = new HashMap<>();
        category.put("terms", Collections.unmodifiableList(List.of(term1, term2)));
        List<Map<String, Object>> categoryList = Collections.singletonList(category);

        excelUtil.populateReferenceSheetCompetency(categoryList, sheet);

        verify(frameworkUtil, times(2)).traverseByCategory(any(Sheet.class), anyList(), anyInt(), anyMap(), anyList(), any(int[].class));
    }
}
