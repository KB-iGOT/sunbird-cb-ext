package org.sunbird.calendar.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.lang.reflect.Field;
import java.time.Duration;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CalendarBulkUploadConsumerTest {

    @Mock private CalendarBulkUploadService calendarBulkUploadService;

    private CalendarBulkUploadConsumer consumer;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        consumer = new CalendarBulkUploadConsumer();
        Field field = CalendarBulkUploadConsumer.class.getDeclaredField("calendarBulkUploadService");
        field.setAccessible(true);
        field.set(consumer, calendarBulkUploadService);
    }

    @Test
    void processMessage_validValue_triggersServiceAsync() {
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>("topic1", 0, 0L, "key1", "{\"rootOrgId\":\"org1\"}");

        consumer.processCalendarEventBulkUploadMessage(consumerRecord);

        verify(calendarBulkUploadService, timeout(Duration.ofSeconds(2).toMillis()))
                .initiateCalendarEventBulkUploadProcess("{\"rootOrgId\":\"org1\"}");
    }

    @Test
    void processMessage_blankValue_doesNotInvokeService() {
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>("topic1", 0, 0L, "key1", "");

        consumer.processCalendarEventBulkUploadMessage(consumerRecord);

        verify(calendarBulkUploadService, never()).initiateCalendarEventBulkUploadProcess(anyString());
    }

    @Test
    void processMessage_recordThrowsException_isHandledGracefully() {
        @SuppressWarnings("unchecked")
        ConsumerRecord<String, String> consumerRecord = org.mockito.Mockito.mock(ConsumerRecord.class);
        // First invocation (the pre-try logging statement) returns normally; the second
        // invocation (inside the try block, for the isNoneBlank check) throws, exercising
        // the consumer's catch block. A counter-based answer is used because Mockito's
        // thenReturn().thenThrow() chaining counts the when(...) setup call itself as the
        // first invocation.
        java.util.concurrent.atomic.AtomicInteger callCount = new java.util.concurrent.atomic.AtomicInteger(0);
        when(consumerRecord.value()).thenAnswer(invocation -> {
            if (callCount.getAndIncrement() == 0) {
                return "validValue";
            }
            throw new RuntimeException("corrupt record");
        });

        consumer.processCalendarEventBulkUploadMessage(consumerRecord);

        verify(calendarBulkUploadService, never()).initiateCalendarEventBulkUploadProcess(anyString());
    }
}
