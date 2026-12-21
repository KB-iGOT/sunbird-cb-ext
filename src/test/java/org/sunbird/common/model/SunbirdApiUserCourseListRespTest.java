package org.sunbird.common.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class SunbirdApiUserCourseListRespTest {

    @Test
    void testGettersAndSetters() {
        SunbirdApiUserCourseListResp resp = new SunbirdApiUserCourseListResp();
        SunbirdApiRespParam params = new SunbirdApiRespParam();
        SunbirdApiUserCourseResult result = new SunbirdApiUserCourseResult();

        resp.setId("id1");
        resp.setVer("v1");
        resp.setTs("2021-01-01");
        resp.setParams(params);
        resp.setResponseCode("OK");
        resp.setResult(result);

        assertEquals("id1", resp.getId());
        assertEquals("v1", resp.getVer());
        assertEquals("2021-01-01", resp.getTs());
        assertEquals(params, resp.getParams());
        assertEquals("OK", resp.getResponseCode());
        assertEquals(result, resp.getResult());
    }
}
