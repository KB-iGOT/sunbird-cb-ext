package org.sunbird.org.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class OrgHierarchyTest {

    @Test
    void testNoArgConstructorAndSetters() {
        OrgHierarchy orgHierarchy = new OrgHierarchy();
        assertNull(orgHierarchy.getId());

        orgHierarchy.setId(1);
        orgHierarchy.setOrgName("orgName1");
        orgHierarchy.setChannel("channel1");
        orgHierarchy.setMapId("mapId1");
        orgHierarchy.setOrgCode("orgCode1");
        orgHierarchy.setParentMapId("parentMapId1");
        orgHierarchy.setSbOrgId("sbOrgId1");
        orgHierarchy.setSbRootOrgId("sbRootOrgId1");
        orgHierarchy.setSbOrgType("sbOrgType1");
        orgHierarchy.setSbOrgSubType("sbOrgSubType1");
        orgHierarchy.setL1MapId("l1MapId1");
        orgHierarchy.setL2MapId("l2MapId1");
        orgHierarchy.setL1OrgName("l1OrgName1");
        orgHierarchy.setL2OrgName("l2OrgName1");

        assertEquals(1, orgHierarchy.getId());
        assertEquals("orgName1", orgHierarchy.getOrgName());
        assertEquals("channel1", orgHierarchy.getChannel());
        assertEquals("mapId1", orgHierarchy.getMapId());
        assertEquals("orgCode1", orgHierarchy.getOrgCode());
        assertEquals("parentMapId1", orgHierarchy.getParentMapId());
        assertEquals("sbOrgId1", orgHierarchy.getSbOrgId());
        assertEquals("sbRootOrgId1", orgHierarchy.getSbRootOrgId());
        assertEquals("sbOrgType1", orgHierarchy.getSbOrgType());
        assertEquals("sbOrgSubType1", orgHierarchy.getSbOrgSubType());
        assertEquals("l1MapId1", orgHierarchy.getL1MapId());
        assertEquals("l2MapId1", orgHierarchy.getL2MapId());
        assertEquals("l1OrgName1", orgHierarchy.getL1OrgName());
        assertEquals("l2OrgName1", orgHierarchy.getL2OrgName());
    }

    @Test
    void testAllArgsConstructor() {
        OrgHierarchy orgHierarchy =
                new OrgHierarchy("orgName2", "channel2", "mapId2", "parentMapId2");

        assertEquals("orgName2", orgHierarchy.getOrgName());
        assertEquals("channel2", orgHierarchy.getChannel());
        assertEquals("mapId2", orgHierarchy.getMapId());
        assertEquals("parentMapId2", orgHierarchy.getParentMapId());
    }

    @Test
    void testToOrgInfo() {
        OrgHierarchy orgHierarchy = new OrgHierarchy();
        orgHierarchy.setId(2);
        orgHierarchy.setChannel("channel3");
        orgHierarchy.setOrgName("orgName3");
        orgHierarchy.setMapId("mapId3");
        orgHierarchy.setSbOrgId("sbOrgId3");
        orgHierarchy.setSbOrgType("sbOrgType3");
        orgHierarchy.setSbOrgSubType("sbOrgSubType3");
        orgHierarchy.setSbRootOrgId("sbRootOrgId3");
        orgHierarchy.setL1MapId("l1MapId3");
        orgHierarchy.setL2MapId("l2MapId3");
        orgHierarchy.setL1OrgName("l1OrgName3");
        orgHierarchy.setL2OrgName("l2OrgName3");

        OrgHierarchyInfo info = orgHierarchy.toOrgInfo();

        assertNotNull(info);
        assertEquals(2, info.getId());
        assertEquals("channel3", info.getChannel());
        assertEquals("orgName3", info.getOrgName());
        assertEquals("mapId3", info.getMapId());
        assertEquals("sbOrgId3", info.getSbOrgId());
        assertEquals("sbOrgType3", info.getSbOrgType());
        assertEquals("sbOrgSubType3", info.getSbOrgSubType());
        assertEquals("sbRootOrgId3", info.getSbRootOrgId());
        assertEquals("l1MapId3", info.getL1MapId());
        assertEquals("l2MapId3", info.getL2MapId());
        assertEquals("l1OrgName3", info.getL1OrgName());
        assertEquals("l2OrgName3", info.getL2OrgName());
    }
}
