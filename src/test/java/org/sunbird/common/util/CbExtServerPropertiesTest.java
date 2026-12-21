package org.sunbird.common.util;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CbExtServerProperties is a large, flat Spring @Component made up almost entirely of
 * @Value-injected fields with generated getters/setters (and a handful of computed
 * getters that split a delimited String field into a List/array).
 *
 * Rather than hand-writing 390+ near-identical accessor tests, this test drives every
 * public accessor generically via reflection:
 *   1. Every declared instance field is first force-populated with a safe, type-appropriate,
 *      non-blank value so that computed getters (which call String.split on the backing
 *      field) never NPE regardless of whether a public setter happens to exist for them.
 *   2. Every public single-arg void "setter" method is then invoked with a type-appropriate
 *      dummy value, to exercise the setter method bodies themselves.
 *   3. Every public zero-arg non-void "getter" method (including toString() and the oddly
 *      named qListFromCacheEnabled()) is invoked and asserted not to throw.
 *
 * A couple of targeted tests cover the one real conditional branch in the class
 * (getLatestCoursesAlertUserEmailList's black/blank check).
 */
class CbExtServerPropertiesTest {

    private CbExtServerProperties props;

    @BeforeEach
    void setUp() {
        props = new CbExtServerProperties();
    }

    @Test
    void allAccessorsCanBeExercisedWithoutError() throws Exception {
        Class<?> clazz = CbExtServerProperties.class;

        // Step 1: force every declared instance field to a safe, non-null, non-blank value.
        List<String> fieldFailures = new ArrayList<>();
        for (Field field : clazz.getDeclaredFields()) {
            if (Modifier.isStatic(field.getModifiers())) {
                continue;
            }
            field.setAccessible(true);
            try {
                Object value = dummyValueFor(field.getType());
                if (value != null) {
                    field.set(props, value);
                }
            } catch (Exception e) {
                fieldFailures.add(field.getName() + " -> " + e);
            }
        }
        assertTrue(fieldFailures.isEmpty(), "Failed to seed fields: " + fieldFailures);

        // Step 2: invoke every public setter with a type-appropriate dummy value.
        List<String> setterFailures = new ArrayList<>();
        for (Method method : clazz.getDeclaredMethods()) {
            if (!Modifier.isPublic(method.getModifiers())) {
                continue;
            }
            Class<?>[] paramTypes = method.getParameterTypes();
            if (paramTypes.length == 1 && method.getReturnType() == void.class) {
                try {
                    method.setAccessible(true);
                    method.invoke(props, dummyValueFor(paramTypes[0]));
                } catch (Exception e) {
                    setterFailures.add(method.getName() + " -> " + e);
                }
            }
        }
        assertTrue(setterFailures.isEmpty(), "Setter invocation failures: " + setterFailures);

        // Step 3: invoke every public zero-arg accessor (getters, isXxx, toString, etc).
        List<String> getterFailures = new ArrayList<>();
        int invoked = 0;
        for (Method method : clazz.getDeclaredMethods()) {
            if (!Modifier.isPublic(method.getModifiers())) {
                continue;
            }
            if (method.getParameterTypes().length == 0 && method.getReturnType() != void.class) {
                try {
                    method.setAccessible(true);
                    method.invoke(props);
                    invoked++;
                } catch (Exception e) {
                    getterFailures.add(method.getName() + " -> " + e);
                }
            }
        }
        assertTrue(getterFailures.isEmpty(), "Getter invocation failures: " + getterFailures);
        assertTrue(invoked > 300, "Expected to have exercised a large number of accessors, got " + invoked);
    }

    @Test
    void getLatestCoursesAlertUserEmailListReturnsParsedListWhenNotBlank() {
        props.setLatestCoursesAlertUserEmailList("a@x.com,b@x.com");
        assertEquals(Arrays.asList("a@x.com", "b@x.com"), props.getLatestCoursesAlertUserEmailList());
    }

    @Test
    void getLatestCoursesAlertUserEmailListReturnsEmptyListWhenBlank() {
        props.setLatestCoursesAlertUserEmailList("");
        assertEquals(Collections.emptyList(), props.getLatestCoursesAlertUserEmailList());

        props.setLatestCoursesAlertUserEmailList(null);
        assertEquals(Collections.emptyList(), props.getLatestCoursesAlertUserEmailList());
    }

    @Test
    void toStringContainsKeyFields() {
        props.setWfServiceHost("host1");
        props.setSbUrl("url1");
        String result = props.toString();
        assertNotNull(result);
        assertTrue(result.contains("host1"));
        assertTrue(result.contains("url1"));
    }

    @Test
    void splitBasedGettersParseCommaSeparatedStrings() {
        props.setEsHostList("h1,h2,h3");
        assertEquals(3, props.getEsHostList().length);

        props.setAssessmentLevelParams("p1,p2");
        assertEquals(Arrays.asList("p1", "p2"), props.getAssessmentLevelParams());

        props.setCsvDelimiter(';');
        assertEquals(';', props.getCsvDelimiter());
    }

    @Test
    void plainFieldAccessorsRoundTrip() {
        props.setUserSearchLimit(42);
        assertEquals(42, props.getUserSearchLimit());

        props.setBatchsize(7);
        assertEquals(7, props.getBatchsize());

        props.setUserMultiMapDeptEnabled(true);
        assertTrue(props.isUserMultiMapDeptEnabled());

        props.setqListFromCacheEnabled(true);
        assertTrue(props.qListFromCacheEnabled());

        Map<String, String> map = new HashMap<>();
        map.put("k1", "v1");
        props.setReportMap(map);
        assertEquals(map, props.getReportMap());
    }

    private static Object dummyValueFor(Class<?> type) {
        if (type == String.class) {
            return "value1,value2";
        }
        if (type == int.class || type == Integer.class) {
            return 5;
        }
        if (type == long.class || type == Long.class) {
            return 100L;
        }
        if (type == boolean.class || type == Boolean.class) {
            return true;
        }
        if (type == char.class || type == Character.class) {
            return 'A';
        }
        if (type == double.class || type == Double.class) {
            return 1.5d;
        }
        if (type == float.class || type == Float.class) {
            return 1.5f;
        }
        if (type == short.class || type == Short.class) {
            return (short) 1;
        }
        if (type == byte.class || type == Byte.class) {
            return (byte) 1;
        }
        if (type == String[].class) {
            return new String[] {"a", "b"};
        }
        if (type == List.class) {
            return Arrays.asList("x", "y");
        }
        if (type == Map.class) {
            Map<String, String> m = new HashMap<>();
            m.put("k", "v");
            return m;
        }
        return null;
    }
}
