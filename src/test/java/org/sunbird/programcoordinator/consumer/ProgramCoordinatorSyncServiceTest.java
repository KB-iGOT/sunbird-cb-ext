package org.sunbird.programcoordinator.consumer;

import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.get.GetRequest;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.sunbird.programcoordinator.entity.UserProgramProjection;
import org.sunbird.programcoordinator.repository.ProgramCoordinatorRepository;

import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ProgramCoordinatorSyncServiceTest {

    @Mock
    private RestHighLevelClient sbEsClient;

    @Mock
    private ProgramCoordinatorRepository programCoordinatorRepository;

    @Mock
    private UserProgramProjection activeProjection;

    @Mock
    private GetResponse getResponse;

    @Mock
    private BulkResponse bulkResponse;

    private ProgramCoordinatorSyncService service;

    private static final String USER_ID = "11111111-1111-1111-1111-111111111111";

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new ProgramCoordinatorSyncService(sbEsClient, programCoordinatorRepository);
    }

    @Test
    void syncUserProgramLookup_success_updatesIndex() throws Exception {
        UUID uuid = UUID.fromString(USER_ID);
        when(activeProjection.getUserId()).thenReturn(uuid);
        when(activeProjection.getProgramId()).thenReturn("prog1");
        when(programCoordinatorRepository.findActiveProgramsByUserIds(any()))
                .thenReturn(Collections.singletonList(activeProjection));
        when(programCoordinatorRepository.findInactiveProgramsByUserIds(any()))
                .thenReturn(Collections.emptyList());
        when(getResponse.isExists()).thenReturn(false);
        when(sbEsClient.get(any(GetRequest.class), eq(RequestOptions.DEFAULT))).thenReturn(getResponse);
        when(bulkResponse.hasFailures()).thenReturn(false);
        when(sbEsClient.bulk(any(BulkRequest.class), eq(RequestOptions.DEFAULT))).thenReturn(bulkResponse);

        service.syncUserProgramLookup(Collections.singletonList(USER_ID));

        verify(programCoordinatorRepository).findActiveProgramsByUserIds(any());
        verify(sbEsClient).bulk(any(BulkRequest.class), eq(RequestOptions.DEFAULT));
    }

    @Test
    void syncUserProgramLookup_bulkHasFailures_isHandled() throws Exception {
        UUID uuid = UUID.fromString(USER_ID);
        when(programCoordinatorRepository.findActiveProgramsByUserIds(any()))
                .thenReturn(Collections.singletonList(activeProjection));
        when(activeProjection.getUserId()).thenReturn(uuid);
        when(activeProjection.getProgramId()).thenReturn("prog1");
        when(programCoordinatorRepository.findInactiveProgramsByUserIds(any()))
                .thenReturn(Collections.emptyList());
        when(getResponse.isExists()).thenReturn(false);
        when(sbEsClient.get(any(GetRequest.class), eq(RequestOptions.DEFAULT))).thenReturn(getResponse);
        when(bulkResponse.hasFailures()).thenReturn(true);
        when(bulkResponse.buildFailureMessage()).thenReturn("failure");
        when(sbEsClient.bulk(any(BulkRequest.class), eq(RequestOptions.DEFAULT))).thenReturn(bulkResponse);

        service.syncUserProgramLookup(Collections.singletonList(USER_ID));

        verify(sbEsClient).bulk(any(BulkRequest.class), eq(RequestOptions.DEFAULT));
    }

    @Test
    void syncUserProgramLookup_invalidUserId_doesNotThrow() {
        List<String> userIds = Collections.singletonList("not-a-uuid");

        assertDoesNotThrow(() -> service.syncUserProgramLookup(userIds));
    }

    @Test
    void syncUserProgramLookup_repositoryThrows_isHandledGracefully() {
        when(programCoordinatorRepository.findActiveProgramsByUserIds(any()))
                .thenThrow(new RuntimeException("db down"));

        assertDoesNotThrow(() -> service.syncUserProgramLookup(Collections.singletonList(USER_ID)));
    }
}
