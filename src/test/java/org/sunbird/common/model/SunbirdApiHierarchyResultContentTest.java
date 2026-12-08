package org.sunbird.common.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;

import org.junit.jupiter.api.Test;

class SunbirdApiHierarchyResultContentTest {

	@Test
	void testGettersAndSetters() {
		SunbirdApiHierarchyResultContent content = new SunbirdApiHierarchyResultContent();
		List<SunbirdApiHierarchyResultContent> children = List.of(new SunbirdApiHierarchyResultContent());
		List<SunbirdApiBatchResp> batches = List.of(new SunbirdApiBatchResp());

		content.setParent("parent");
		content.setIdentifier("identifier");
		content.setDownloadUrl("downloadUrl");
		content.setChannel("channel");
		content.setSource("source");
		content.setMimeType("mimeType");
		content.setObjectType("objectType");
		content.setPrimaryCategory("primaryCategory");
		content.setArtifactUrl("artifactUrl");
		content.setContentType("contentType");
		content.setStatus("status");
		content.setName("name");
		content.setCode("code");
		content.setStreamingUrl("streamingUrl");
		content.setChildren(children);
		content.setBatches(batches);
		content.setLeafNodesCount(5);

		assertEquals("parent", content.getParent());
		assertEquals("identifier", content.getIdentifier());
		assertEquals("downloadUrl", content.getDownloadUrl());
		assertEquals("channel", content.getChannel());
		assertEquals("source", content.getSource());
		assertEquals("mimeType", content.getMimeType());
		assertEquals("objectType", content.getObjectType());
		assertEquals("primaryCategory", content.getPrimaryCategory());
		assertEquals("artifactUrl", content.getArtifactUrl());
		assertEquals("contentType", content.getContentType());
		assertEquals("status", content.getStatus());
		assertEquals("name", content.getName());
		assertEquals("code", content.getCode());
		assertEquals("streamingUrl", content.getStreamingUrl());
		assertEquals(children, content.getChildren());
		assertEquals(batches, content.getBatches());
		assertEquals(5, content.getLeafNodesCount());
	}
}
