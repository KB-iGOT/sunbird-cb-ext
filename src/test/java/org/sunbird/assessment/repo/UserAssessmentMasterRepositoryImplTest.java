package org.sunbird.assessment.repo;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.data.cassandra.core.CassandraBatchOperations;
import org.springframework.data.cassandra.core.CassandraOperations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class UserAssessmentMasterRepositoryImplTest {

    @Mock
    private CassandraOperations cassandraOperations;

    @Mock
    private CassandraBatchOperations batchOperations;

    private UserAssessmentMasterRepositoryImpl repository;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        when(cassandraOperations.batchOps()).thenReturn(batchOperations);
        repository = new UserAssessmentMasterRepositoryImpl(cassandraOperations);
    }

    @Test
    void updateAssessmentInsertsBothMasterAndSummaryWhenSummaryPrimaryKeyIsPresent() {
        UserAssessmentMasterModel masterModel = new UserAssessmentMasterModel();
        UserAssessmentSummaryModel summaryModel = new UserAssessmentSummaryModel();
        summaryModel.setPrimaryKey(new UserAssessmentSummaryPrimaryKeyModel());

        UserAssessmentMasterModel result = repository.updateAssessment(masterModel, summaryModel);

        assertEquals(masterModel, result);
        verify(batchOperations).insert(masterModel);
        verify(batchOperations).insert(summaryModel);
        verify(batchOperations).execute();
    }

    @Test
    void updateAssessmentSkipsSummaryInsertWhenSummaryPrimaryKeyIsAbsent() {
        UserAssessmentMasterModel masterModel = new UserAssessmentMasterModel();
        UserAssessmentSummaryModel summaryModel = new UserAssessmentSummaryModel();
        summaryModel.setPrimaryKey(null);

        UserAssessmentMasterModel result = repository.updateAssessment(masterModel, summaryModel);

        assertEquals(masterModel, result);
        verify(batchOperations).insert(masterModel);
        verify(batchOperations, never()).insert(summaryModel);
        verify(batchOperations).execute();
    }
}
