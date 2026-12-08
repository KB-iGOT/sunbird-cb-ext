package org.sunbird.assessment.repo;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class CohortUsersTest {

    @Test
    void testGettersAndSetters() {
        CohortUsers cohortUsers = new CohortUsers();

        cohortUsers.setFirst_name("John");
        cohortUsers.setLast_name("Doe");
        cohortUsers.setEmail("john.doe@example.com");
        cohortUsers.setDesc("description1");
        cohortUsers.setUser_id("user1");
        cohortUsers.setDepartment("dept1");
        cohortUsers.setPhone_No("1234567890");
        cohortUsers.setDesignation("designation1");
        cohortUsers.setUserLocation("location1");
        cohortUsers.setCity("city1");

        assertEquals("John", cohortUsers.getFirst_name());
        assertEquals("Doe", cohortUsers.getLast_name());
        assertEquals("john.doe@example.com", cohortUsers.getEmail());
        assertEquals("description1", cohortUsers.getDesc());
        assertEquals("user1", cohortUsers.getUser_id());
        assertEquals("dept1", cohortUsers.getDepartment());
        assertEquals("1234567890", cohortUsers.getPhone_No());
        assertEquals("designation1", cohortUsers.getDesignation());
        assertEquals("location1", cohortUsers.getUserLocation());
        assertEquals("city1", cohortUsers.getCity());
    }
}
