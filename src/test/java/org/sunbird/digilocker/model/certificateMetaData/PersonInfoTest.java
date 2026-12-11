package org.sunbird.digilocker.model.certificateMetaData;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class PersonInfoTest {

    @Test
    void testDefaultConstructor() {
        PersonInfo personInfo = new PersonInfo();
        assertEquals("", personInfo.getUid());
        assertEquals("", personInfo.getTitle());
        assertEquals("", personInfo.getName());
        assertEquals("", personInfo.getDob());
        assertEquals("", personInfo.getAge());
        assertEquals("", personInfo.getSwd());
        assertEquals("", personInfo.getSwdIndicator());
        assertEquals("", personInfo.getMotherName());
        assertEquals("", personInfo.getGender());
        assertEquals("", personInfo.getMaritalStatus());
        assertEquals("", personInfo.getRelationWithHof());
        assertEquals("", personInfo.getDisabilityStatus());
        assertEquals("", personInfo.getCategory());
        assertEquals("", personInfo.getReligion());
        assertEquals("", personInfo.getPhone());
        assertEquals("", personInfo.getEmail());
        assertNotNull(personInfo.getAddress());
        assertNotNull(personInfo.getPhoto());
    }

    @Test
    void testGettersAndSetters() {
        PersonInfo personInfo = new PersonInfo();
        Address address = new Address();
        Photo photo = new Photo();

        personInfo.setUid("uid1");
        personInfo.setTitle("Mr");
        personInfo.setName("John Doe");
        personInfo.setDob("1990-01-01");
        personInfo.setAge("30");
        personInfo.setSwd("swd1");
        personInfo.setSwdIndicator("Y");
        personInfo.setMotherName("Jane Doe");
        personInfo.setGender("M");
        personInfo.setMaritalStatus("Single");
        personInfo.setRelationWithHof("Self");
        personInfo.setDisabilityStatus("None");
        personInfo.setCategory("General");
        personInfo.setReligion("None");
        personInfo.setPhone("9999999999");
        personInfo.setEmail("john@example.com");
        personInfo.setAddress(address);
        personInfo.setPhoto(photo);

        assertEquals("uid1", personInfo.getUid());
        assertEquals("Mr", personInfo.getTitle());
        assertEquals("John Doe", personInfo.getName());
        assertEquals("1990-01-01", personInfo.getDob());
        assertEquals("30", personInfo.getAge());
        assertEquals("swd1", personInfo.getSwd());
        assertEquals("Y", personInfo.getSwdIndicator());
        assertEquals("Jane Doe", personInfo.getMotherName());
        assertEquals("M", personInfo.getGender());
        assertEquals("Single", personInfo.getMaritalStatus());
        assertEquals("Self", personInfo.getRelationWithHof());
        assertEquals("None", personInfo.getDisabilityStatus());
        assertEquals("General", personInfo.getCategory());
        assertEquals("None", personInfo.getReligion());
        assertEquals("9999999999", personInfo.getPhone());
        assertEquals("john@example.com", personInfo.getEmail());
        assertEquals(address, personInfo.getAddress());
        assertEquals(photo, personInfo.getPhoto());
    }
}
