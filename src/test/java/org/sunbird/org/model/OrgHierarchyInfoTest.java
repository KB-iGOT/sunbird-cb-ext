package org.sunbird.org.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class OrgHierarchyInfoTest {

	@Test
	void testGettersAndSetters() {
		OrgHierarchyInfo info = new OrgHierarchyInfo();

		info.setId(1);
		info.setOrgName("orgName");
		info.setChannel("channel");
		info.setMapId("mapId");
		info.setOrgCode("orgCode");
		info.setParentMapId("parentMapId");
		info.setSbOrgId("sbOrgId");
		info.setSbRootOrgId("sbRootOrgId");
		info.setSbOrgType("sbOrgType");
		info.setSbOrgSubType("sbOrgSubType");
		info.setL1MapId("l1MapId");
		info.setL2MapId("l2MapId");
		info.setL3MapId("l3MapId");
		info.setL1OrgName("l1OrgName");
		info.setL2OrgName("l2OrgName");

		assertEquals(1, info.getId());
		assertEquals("orgName", info.getOrgName());
		assertEquals("channel", info.getChannel());
		assertEquals("mapId", info.getMapId());
		assertEquals("orgCode", info.getOrgCode());
		assertEquals("parentMapId", info.getParentMapId());
		assertEquals("sbOrgId", info.getSbOrgId());
		assertEquals("sbRootOrgId", info.getSbRootOrgId());
		assertEquals("sbOrgType", info.getSbOrgType());
		assertEquals("sbOrgSubType", info.getSbOrgSubType());
		assertEquals("l1MapId", info.getL1MapId());
		assertEquals("l2MapId", info.getL2MapId());
		assertEquals("l3MapId", info.getL3MapId());
		assertEquals("l1OrgName", info.getL1OrgName());
		assertEquals("l2OrgName", info.getL2OrgName());
	}
}
