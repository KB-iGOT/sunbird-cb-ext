package org.sunbird.org.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class CustomResponseDTOTest {

    @Test
    void testSettersAndGetters() {
        CustomResponseDTO dto = new CustomResponseDTO();
        assertNull(dto.getParams());

        Params params = new Params();
        Result result = new Result();

        dto.setParams(params);
        dto.setResult(result);
        dto.setResponseCode("OK");

        assertEquals(params, dto.getParams());
        assertEquals(result, dto.getResult());
        assertEquals("OK", dto.getResponseCode());
    }
}
