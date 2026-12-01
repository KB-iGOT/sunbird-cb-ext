package org.sunbird.ratings.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.sunbird.common.model.SBApiResponse;
import org.sunbird.ratings.model.LookupRequest;
import org.sunbird.ratings.model.RequestRating;
import org.sunbird.ratings.service.RatingService;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class RatingsControllerTest {

    @Mock private RatingService ratingService;

    private RatingsController controller;

    @BeforeEach
    void setUp() throws Exception {
        MockitoAnnotations.openMocks(this);
        controller = new RatingsController();
        java.lang.reflect.Field field = RatingsController.class.getDeclaredField("ratingService");
        field.setAccessible(true);
        field.set(controller, ratingService);
    }

    private SBApiResponse okResponse() {
        SBApiResponse response = new SBApiResponse();
        response.setResponseCode(HttpStatus.OK);
        return response;
    }

    @Test
    void upsertRating_delegatesToService() {
        RequestRating request = new RequestRating();
        SBApiResponse response = okResponse();
        when(ratingService.upsertRating(request)).thenReturn(response);

        ResponseEntity<?> result = controller.upsertRating(request);

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertSame(response, result.getBody());
    }

    @Test
    void getRating_delegatesToService() {
        SBApiResponse response = okResponse();
        when(ratingService.getRatings("act1", "course", "user1", "token")).thenReturn(response);

        ResponseEntity<?> result = controller.getRating("act1", "course", "user1", "token");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        verify(ratingService).getRatings("act1", "course", "user1", "token");
    }

    @Test
    void getRatingSummary_delegatesToService() {
        SBApiResponse response = okResponse();
        when(ratingService.getRatingSummary("act1", "course")).thenReturn(response);

        ResponseEntity<?> result = controller.getRatingSummary("act1", "course");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        verify(ratingService).getRatingSummary("act1", "course");
    }

    @Test
    void ratingLookUp_delegatesToService() {
        LookupRequest request = new LookupRequest();
        SBApiResponse response = okResponse();
        when(ratingService.ratingLookUp(request)).thenReturn(response);

        ResponseEntity<?> result = controller.ratingLookUp(request);

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertSame(response, result.getBody());
    }

    @Test
    void readRating_delegatesToService() {
        Map<String, Object> request = new HashMap<>();
        SBApiResponse response = okResponse();
        when(ratingService.readRatings(anyMap())).thenReturn(response);

        ResponseEntity<?> result = controller.readRating(request);

        assertEquals(HttpStatus.OK, result.getStatusCode());
        verify(ratingService).readRatings(request);
    }

    @Test
    void updateRatingsMetaData_delegatesToService() {
        SBApiResponse response = okResponse();
        when(ratingService.updateRatingsMetaData()).thenReturn(response);

        ResponseEntity<?> result = controller.updateRatingsMetaData();

        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertSame(response, result.getBody());
    }

    @Test
    void updateAdditionalTag_delegatesToService() {
        SBApiResponse response = okResponse();
        when(ratingService.updateAdditionalTag("mostEnrolled")).thenReturn(response);

        ResponseEntity<?> result = controller.updateAdditionalTag("mostEnrolled");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        verify(ratingService).updateAdditionalTag("mostEnrolled");
    }

    @Test
    void getRatingTopReviewsSummary_delegatesToService() {
        SBApiResponse response = okResponse();
        when(ratingService.getTopReviewsForUserByOrgID("org1")).thenReturn(response);

        ResponseEntity<?> result = controller.getRatingTopReviewsSummary("org1");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        verify(ratingService).getTopReviewsForUserByOrgID("org1");
    }

    @Test
    void getRatingForVolunteer_delegatesToServiceWithEmptyUserId() {
        SBApiResponse response = okResponse();
        when(ratingService.getRatings(eq("act1"), eq("course"), eq(""), eq("token"))).thenReturn(response);

        ResponseEntity<?> result = controller.getRatingForVolunteer("act1", "course", "token");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        verify(ratingService).getRatings("act1", "course", "", "token");
    }

    @Test
    void getRatingForPublic_delegatesToServiceWithEmptyUserId() {
        SBApiResponse response = okResponse();
        when(ratingService.getRatings(eq("act1"), eq("course"), eq(""), eq("token"))).thenReturn(response);

        ResponseEntity<?> result = controller.getRatingForPublic("act1", "course", "token");

        assertEquals(HttpStatus.OK, result.getStatusCode());
        verify(ratingService).getRatings("act1", "course", "", "token");
    }
}
