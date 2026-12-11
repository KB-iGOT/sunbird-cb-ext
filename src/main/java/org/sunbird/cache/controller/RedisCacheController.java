package org.sunbird.cache.controller;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.sunbird.cache.service.RedisCacheService;
import org.sunbird.common.model.SBApiResponse;

@RestController
public class RedisCacheController {

   
    private final RedisCacheService redisCacheService;

    public RedisCacheController(RedisCacheService redisCacheService) {
           
           this.redisCacheService = redisCacheService;
    }


    @DeleteMapping("/redis")
    public ResponseEntity<?> deleteCache() throws Exception {
        SBApiResponse response = redisCacheService.deleteCache();
        return new ResponseEntity<>(response, response.getResponseCode());
    }

    @GetMapping("/redis")
    public ResponseEntity<?> getKeys() throws Exception {
        SBApiResponse response = redisCacheService.getKeys();
        return new ResponseEntity<>(response, response.getResponseCode());
    }

    @GetMapping("/redis/values")
    public ResponseEntity<?> getKeysAndValues() throws Exception {
        SBApiResponse response = redisCacheService.getKeysAndValues();
        return new ResponseEntity<>(response, response.getResponseCode());
    }

}