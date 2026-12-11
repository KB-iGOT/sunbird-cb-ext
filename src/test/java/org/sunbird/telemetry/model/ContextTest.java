package org.sunbird.telemetry.model;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class ContextTest {

    @Test
    void testNoArgConstructorAndSetters() {
        Context context = new Context();
        assertNull(context.getChannel());

        Pdata pdata = new Pdata();
        Rollup rollup = new Rollup();
        List<Object> cdata = new ArrayList<>();
        cdata.add("item1");

        context.setChannel(123L);
        context.setPdata(pdata);
        context.setEnv("env1");
        context.setCdata(cdata);
        context.setRollup(rollup);

        assertEquals(123L, context.getChannel());
        assertEquals(pdata, context.getPdata());
        assertEquals("env1", context.getEnv());
        assertEquals(cdata, context.getCdata());
        assertEquals(rollup, context.getRollup());
    }

    @Test
    void testAllArgsConstructor() {
        Pdata pdata = new Pdata();
        Rollup rollup = new Rollup();
        List<Object> cdata = new ArrayList<>();
        cdata.add("item2");

        Context context = new Context(456L, pdata, "env2", cdata, rollup);

        assertEquals(456L, context.getChannel());
        assertEquals(pdata, context.getPdata());
        assertEquals("env2", context.getEnv());
        assertEquals(cdata, context.getCdata());
        assertEquals(rollup, context.getRollup());
    }
}
