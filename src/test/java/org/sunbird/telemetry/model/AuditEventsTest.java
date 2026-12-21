package org.sunbird.telemetry.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class AuditEventsTest {

    @Test
    void testNoArgConstructorAndSetters() {
        AuditEvents auditEvents = new AuditEvents();
        assertNull(auditEvents.getEid());

        Actor actor = new Actor();
        Context context = new Context();
        Edata edata = new Edata();
        Object object = new Object();

        auditEvents.setEid("eid1");
        auditEvents.setEts(1000L);
        auditEvents.setVer("1.0");
        auditEvents.setMid("mid1");
        auditEvents.setActor(actor);
        auditEvents.setContext(context);
        auditEvents.setObject(object);
        auditEvents.setEdata(edata);

        assertEquals("eid1", auditEvents.getEid());
        assertEquals(1000L, auditEvents.getEts());
        assertEquals("1.0", auditEvents.getVer());
        assertEquals("mid1", auditEvents.getMid());
        assertEquals(actor, auditEvents.getActor());
        assertEquals(context, auditEvents.getContext());
        assertEquals(object, auditEvents.getObject());
        assertEquals(edata, auditEvents.getEdata());
    }

    @Test
    void testAllArgsConstructor() {
        Actor actor = new Actor();
        Context context = new Context();
        Edata edata = new Edata();
        Object object = new Object();

        AuditEvents auditEvents =
                new AuditEvents("eid2", 2000L, "2.0", "mid2", actor, context, object, edata);

        assertEquals("eid2", auditEvents.getEid());
        assertEquals(2000L, auditEvents.getEts());
        assertEquals("2.0", auditEvents.getVer());
        assertEquals("mid2", auditEvents.getMid());
        assertEquals(actor, auditEvents.getActor());
        assertEquals(context, auditEvents.getContext());
        assertEquals(object, auditEvents.getObject());
        assertEquals(edata, auditEvents.getEdata());
    }
}
