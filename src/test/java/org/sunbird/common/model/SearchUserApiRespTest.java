package org.sunbird.common.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SearchUserApiRespTest {

    @Test
    void testGettersAndSetters() {
        SunbirdApiRespParam params = new SunbirdApiRespParam("msg-1");
        SearchUserApiRespResult result = new SearchUserApiRespResult();

        SearchUserApiResp resp = new SearchUserApiResp();
        resp.setId("id-1");
        resp.setVer("v1");
        resp.setEts("12345");
        resp.setParams(params);
        resp.setResponseCode("OK");
        resp.setResult(result);

        assertEquals("id-1", resp.getId());
        assertEquals("v1", resp.getVer());
        assertEquals("12345", resp.getEts());
        assertEquals(params, resp.getParams());
        assertEquals("OK", resp.getResponseCode());
        assertEquals(result, resp.getResult());
    }

    @Test
    void testToString() {
        SearchUserApiResp resp = new SearchUserApiResp();
        resp.setId("id-2");
        resp.setResponseCode("OK");

        String result = resp.toString();

        assertTrue(result.contains("id-2"));
        assertTrue(result.contains("OK"));
    }
}
