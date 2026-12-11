package org.sunbird.bpreports.postgres.entity;

import org.junit.jupiter.api.Test;

import java.util.Date;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class WfStatusEntityTest {

    @Test
    void testGettersAndSetters() {
        WfStatusEntity entity = new WfStatusEntity();
        Date createdOn = new Date();
        Date updatedOn = new Date();

        entity.setWfId("wf1");
        entity.setUserId("user1");
        entity.setRootOrg("rootOrg1");
        entity.setOrg("org1");
        entity.setActorUUID("actor1");
        entity.setCurrentStatus("ACTIVE");
        entity.setApplicationId("app1");
        entity.setInWorkflow(true);
        entity.setServiceName("service1");
        entity.setCreatedOn(createdOn);
        entity.setLastUpdatedOn(updatedOn);
        entity.setUpdateFieldValues("fieldValues");
        entity.setDeptName("dept1");
        entity.setComment("comment1");
        entity.setModificationHistory("history1");
        entity.setAdditionalProperties("props1");
        entity.setRequestType("type1");
        entity.setOrgTansferRequest(true);

        assertEquals("wf1", entity.getWfId());
        assertEquals("user1", entity.getUserId());
        assertEquals("rootOrg1", entity.getRootOrg());
        assertEquals("org1", entity.getOrg());
        assertEquals("actor1", entity.getActorUUID());
        assertEquals("ACTIVE", entity.getCurrentStatus());
        assertEquals("app1", entity.getApplicationId());
        assertEquals(true, entity.getInWorkflow());
        assertEquals("service1", entity.getServiceName());
        assertEquals(createdOn, entity.getCreatedOn());
        assertEquals(updatedOn, entity.getLastUpdatedOn());
        assertEquals("fieldValues", entity.getUpdateFieldValues());
        assertEquals("dept1", entity.getDeptName());
        assertEquals("comment1", entity.getComment());
        assertEquals("history1", entity.getModificationHistory());
        assertEquals("props1", entity.getAdditionalProperties());
        assertEquals("type1", entity.getRequestType());
        assertEquals(true, entity.isOrgTansferRequest());
    }

    @Test
    void testDefaultOrgTransferRequest() {
        WfStatusEntity entity = new WfStatusEntity();
        assertFalse(entity.isOrgTansferRequest());
    }
}
