package org.sunbird.common.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class OpenSaberApiRespTest {

    @Test
    void gettersAndSetters_roundTripValues() {
        OpenSaberApiResp resp = new OpenSaberApiResp();
        SunbirdApiRespParam params = new SunbirdApiRespParam("msg1");
        OpenSaberApiRespResult result = new OpenSaberApiRespResult();

        resp.setId("id1");
        resp.setVer("v1");
        resp.setEts("ets1");
        resp.setParams(params);
        resp.setResponseCode("OK");
        resp.setResult(result);

        assertEquals("id1", resp.getId());
        assertEquals("v1", resp.getVer());
        assertEquals("ets1", resp.getEts());
        assertEquals(params, resp.getParams());
        assertEquals("OK", resp.getResponseCode());
        assertEquals(result, resp.getResult());
    }
}
