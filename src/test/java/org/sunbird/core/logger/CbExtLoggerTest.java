package org.sunbird.core.logger;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CbExtLoggerTest {

    private CbExtLogger logger;

    @BeforeEach
    void setUp() {
        Configurator.setLevel(CbExtLoggerTest.class.getName(), Level.TRACE);
        logger = new CbExtLogger(CbExtLoggerTest.class.getName());
    }

    @Test
    void constructorCapturesEnabledFlags() {
        assertTrue(logger.isDebugEnabled());
        assertTrue(logger.isInfoEnabled());
        assertTrue(logger.isTraceEnabled());
    }

    @Test
    void constructorCapturesDisabledFlagsWhenLevelIsHigh() {
        Configurator.setLevel(CbExtLoggerTest.class.getName() + ".disabled", Level.ERROR);
        CbExtLogger quietLogger = new CbExtLogger(CbExtLoggerTest.class.getName() + ".disabled");
        assertFalse(quietLogger.isDebugEnabled());
        assertFalse(quietLogger.isInfoEnabled());
        assertFalse(quietLogger.isTraceEnabled());
    }

    @Test
    void debugLogsWithoutThrowing() {
        assertDoesNotThrow(() -> logger.debug("debug message"));
    }

    @Test
    void infoLogsWithoutThrowing() {
        assertDoesNotThrow(() -> logger.info("info message"));
    }

    @Test
    void warnLogsWithoutThrowing() {
        assertDoesNotThrow(() -> logger.warn("warn message"));
    }

    @Test
    void traceLogsWithoutThrowing() {
        assertDoesNotThrow(() -> logger.trace("trace message"));
    }

    @Test
    void performanceLogsWithoutThrowing() {
        assertDoesNotThrow(() -> logger.performance("perf message"));
    }

    @Test
    void errorWithExceptionOnlyLogsSerializedMessage() {
        assertDoesNotThrow(() -> logger.error(new RuntimeException("boom")));
    }

    @Test
    void errorWithExceptionHavingNullMessageStillLogs() {
        assertDoesNotThrow(() -> logger.error(new RuntimeException()));
    }

    @Test
    void errorWithMessageAndExceptionLogsBoth() {
        assertDoesNotThrow(() -> logger.error("something failed", new RuntimeException("boom")));
    }

    @Test
    void fatalWithExceptionLogsSerializedMessage() {
        assertDoesNotThrow(() -> logger.fatal(new RuntimeException("fatal boom")));
    }

    @Test
    void fatalWithExceptionHavingNullMessageStillLogs() {
        assertDoesNotThrow(() -> logger.fatal(new RuntimeException()));
    }
}
