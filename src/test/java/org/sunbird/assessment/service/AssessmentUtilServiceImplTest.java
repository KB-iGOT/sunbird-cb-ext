package org.sunbird.assessment.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sunbird.assessment.model.QuestionSet;
import org.sunbird.core.exception.ApplicationLogicError;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AssessmentUtilServiceImplTest {

    private AssessmentUtilServiceImpl service;

    @BeforeEach
    void setUp() {
        service = new AssessmentUtilServiceImpl();
    }

    // ---------- builders ----------

    private Map<String, Object> mcqOption(String optionId, boolean isCorrect, boolean userSelected) {
        Map<String, Object> option = new HashMap<>();
        option.put(AssessmentUtilServiceImpl.OPTION_ID, optionId);
        option.put(AssessmentUtilServiceImpl.IS_CORRECT, isCorrect);
        option.put(AssessmentUtilServiceImpl.USER_SELECTED, userSelected);
        return option;
    }

    private Map<String, Object> mcqQuestion(String questionId, String questionType, List<Map<String, Object>> options) {
        Map<String, Object> question = new HashMap<>();
        question.put(AssessmentUtilServiceImpl.QUESTION_ID, questionId);
        if (questionType != null) {
            question.put(AssessmentUtilServiceImpl.QUESTION_TYPE, questionType);
        }
        question.put(AssessmentUtilServiceImpl.OPTIONS, options);
        return question;
    }

    private Map<String, Object> mtfOption(String optionId, boolean isCorrect, String text, String match, String response) {
        Map<String, Object> option = new HashMap<>();
        option.put(AssessmentUtilServiceImpl.OPTION_ID, optionId);
        option.put(AssessmentUtilServiceImpl.IS_CORRECT, isCorrect);
        option.put("text", text);
        option.put("match", match);
        if (response != null) {
            option.put(AssessmentUtilServiceImpl.RESPONSE, response);
        }
        return option;
    }

    private Map<String, Object> fitbOption(String optionId, boolean isCorrect, String text, String response) {
        Map<String, Object> option = new HashMap<>();
        option.put(AssessmentUtilServiceImpl.OPTION_ID, optionId);
        option.put(AssessmentUtilServiceImpl.IS_CORRECT, isCorrect);
        option.put("text", text);
        if (response != null) {
            option.put(AssessmentUtilServiceImpl.RESPONSE, response);
        }
        return option;
    }

    // ---------- validateAssessment(questions) : single-arg ----------

    @Test
    void validateAssessment_singleArg_mcqCorrectAnswer() {
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(mcqOption("opt1", true, true));
        options.add(mcqOption("opt2", false, false));
        List<Map<String, Object>> questions = new ArrayList<>();
        questions.add(mcqQuestion("q1", AssessmentUtilServiceImpl.MCQ_SCA, options));

        Map<String, Object> result = service.validateAssessment(questions);

        assertEquals(1, result.get("correct"));
        assertEquals(0, result.get("incorrect"));
        assertEquals(0, result.get("blank"));
        assertEquals(100.0, result.get("result"));
    }

    @Test
    void validateAssessment_singleArg_mcqIncorrectAnswer() {
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(mcqOption("opt1", true, false));
        options.add(mcqOption("opt2", false, true));
        List<Map<String, Object>> questions = new ArrayList<>();
        questions.add(mcqQuestion("q1", AssessmentUtilServiceImpl.MCQ_MCA, options));

        Map<String, Object> result = service.validateAssessment(questions);

        assertEquals(0, result.get("correct"));
        assertEquals(1, result.get("incorrect"));
    }

    @Test
    void validateAssessment_singleArg_mcqBlankAnswer() {
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(mcqOption("opt1", true, false));
        options.add(mcqOption("opt2", false, false));
        List<Map<String, Object>> questions = new ArrayList<>();
        questions.add(mcqQuestion("q1", AssessmentUtilServiceImpl.MCQ_SCA, options));

        Map<String, Object> result = service.validateAssessment(questions);

        assertEquals(1, result.get("blank"));
    }

    @Test
    void validateAssessment_singleArg_mtfCorrectAnswer() {
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(mtfOption("opt1", true, "Left", "Right", "right"));
        List<Map<String, Object>> questions = new ArrayList<>();
        questions.add(mcqQuestion("q1", "mtf", options));

        Map<String, Object> result = service.validateAssessment(questions);

        assertEquals(1, result.get("correct"));
    }

    @Test
    void validateAssessment_singleArg_fitbCorrectAnswer() {
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(fitbOption("opt1", true, "blue", "blue"));
        List<Map<String, Object>> questions = new ArrayList<>();
        questions.add(mcqQuestion("q1", "fitb", options));

        Map<String, Object> result = service.validateAssessment(questions);

        assertEquals(1, result.get("correct"));
    }

    @Test
    void validateAssessment_singleArg_noQuestionTypeUsesDefaultBranch() {
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(mcqOption("opt1", true, true));
        List<Map<String, Object>> questions = new ArrayList<>();
        questions.add(mcqQuestion("q1", null, options));

        Map<String, Object> result = service.validateAssessment(questions);

        assertEquals(1, result.get("correct"));
    }

    @Test
    void validateAssessment_singleArg_unknownQuestionTypeFallsIntoDefaultCaseAndIsBlank() {
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(mcqOption("opt1", true, true));
        List<Map<String, Object>> questions = new ArrayList<>();
        questions.add(mcqQuestion("q1", "essay", options));

        Map<String, Object> result = service.validateAssessment(questions);

        assertEquals(1, result.get("blank"));
    }

    @Test
    void validateAssessment_singleArg_multipleQuestionsMixedResults() {
        List<Map<String, Object>> correctOptions = new ArrayList<>();
        correctOptions.add(mcqOption("opt1", true, true));
        List<Map<String, Object>> incorrectOptions = new ArrayList<>();
        incorrectOptions.add(mcqOption("opt1", true, false));
        incorrectOptions.add(mcqOption("opt2", false, true));

        List<Map<String, Object>> questions = new ArrayList<>();
        questions.add(mcqQuestion("q1", AssessmentUtilServiceImpl.MCQ_SCA, correctOptions));
        questions.add(mcqQuestion("q2", AssessmentUtilServiceImpl.MCQ_SCA, incorrectOptions));

        Map<String, Object> result = service.validateAssessment(questions);

        assertEquals(1, result.get("correct"));
        assertEquals(1, result.get("incorrect"));
        assertEquals(50.0, result.get("result"));
    }

    @Test
    void validateAssessment_singleArg_exceptionWrappedInApplicationLogicError() {
        List<Map<String, Object>> questions = new ArrayList<>();
        Map<String, Object> badQuestion = new HashMap<>();
        badQuestion.put(AssessmentUtilServiceImpl.QUESTION_ID, "q1");
        badQuestion.put(AssessmentUtilServiceImpl.QUESTION_TYPE, AssessmentUtilServiceImpl.MCQ_SCA);
        // Missing OPTIONS entirely -> NPE inside getAnswers/validateAssessment, wrapped by catch block.
        questions.add(badQuestion);

        assertThrows(ApplicationLogicError.class, () -> service.validateAssessment(questions));
    }

    // ---------- validateAssessment(questions, answers) : two-arg ----------

    private Map<String, Object> userMcqOption(String optionId, boolean userSelected) {
        Map<String, Object> option = new HashMap<>();
        option.put(AssessmentUtilServiceImpl.OPTION_ID, optionId);
        option.put(AssessmentUtilServiceImpl.USER_SELECTED, userSelected);
        return option;
    }

    private Map<String, Object> userQuestion(String questionId, String questionType, List<Map<String, Object>> options) {
        Map<String, Object> question = new HashMap<>();
        question.put(AssessmentUtilServiceImpl.QUESTION_ID, questionId);
        if (questionType != null) {
            question.put(AssessmentUtilServiceImpl.QUESTION_TYPE, questionType);
        }
        question.put(AssessmentUtilServiceImpl.OPTIONS, options);
        return question;
    }

    @Test
    void validateAssessment_twoArg_mcqCorrectAnswer() {
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(userMcqOption("opt1", true));
        List<Map<String, Object>> questions = new ArrayList<>();
        questions.add(userQuestion("q1", AssessmentUtilServiceImpl.MCQ_SCA, options));

        Map<String, Object> answers = new HashMap<>();
        answers.put("q1", new ArrayList<>(List.of("opt1")));

        Map<String, Object> result = service.validateAssessment(questions, answers);

        assertEquals(1, result.get("correct"));
        assertEquals(100.0, result.get("result"));
    }

    @Test
    void validateAssessment_twoArg_mtfCorrectAnswer() {
        List<Map<String, Object>> options = new ArrayList<>();
        Map<String, Object> option = new HashMap<>();
        option.put(AssessmentUtilServiceImpl.OPTION_ID, "opt1");
        option.put("text", "Left");
        option.put(AssessmentUtilServiceImpl.RESPONSE, "Right");
        options.add(option);
        List<Map<String, Object>> questions = new ArrayList<>();
        questions.add(userQuestion("q1", "mtf", options));

        Map<String, Object> answers = new HashMap<>();
        answers.put("q1", new ArrayList<>(List.of("opt1-left-right")));

        Map<String, Object> result = service.validateAssessment(questions, answers);

        assertEquals(1, result.get("correct"));
    }

    @Test
    void validateAssessment_twoArg_fitbIncorrectAnswer() {
        List<Map<String, Object>> options = new ArrayList<>();
        Map<String, Object> option = new HashMap<>();
        option.put(AssessmentUtilServiceImpl.OPTION_ID, "opt1");
        option.put(AssessmentUtilServiceImpl.RESPONSE, "wrong");
        options.add(option);
        List<Map<String, Object>> questions = new ArrayList<>();
        questions.add(userQuestion("q1", "fitb", options));

        Map<String, Object> answers = new HashMap<>();
        answers.put("q1", new ArrayList<>(List.of("opt1-blue")));

        Map<String, Object> result = service.validateAssessment(questions, answers);

        assertEquals(1, result.get("incorrect"));
    }

    @Test
    void validateAssessment_twoArg_noQuestionTypeDefaultBranchBlank() {
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(userMcqOption("opt1", false));
        List<Map<String, Object>> questions = new ArrayList<>();
        questions.add(userQuestion("q1", null, options));

        Map<String, Object> answers = new HashMap<>();
        answers.put("q1", new ArrayList<>(List.of("opt1")));

        Map<String, Object> result = service.validateAssessment(questions, answers);

        assertEquals(1, result.get("blank"));
    }

    @Test
    void validateAssessment_twoArg_exceptionWrappedInApplicationLogicError() {
        List<Map<String, Object>> questions = new ArrayList<>();
        Map<String, Object> badQuestion = new HashMap<>();
        badQuestion.put(AssessmentUtilServiceImpl.QUESTION_ID, "q1");
        badQuestion.put(AssessmentUtilServiceImpl.QUESTION_TYPE, AssessmentUtilServiceImpl.MCQ_SCA);
        questions.add(badQuestion);

        Map<String, Object> emptyAnswers = new HashMap<>();
        assertThrows(ApplicationLogicError.class, () -> service.validateAssessment(questions, emptyAnswers));
    }

    // ---------- getAnswerKeyForAssessmentAuthoringPreview ----------

    @Test
    void getAnswerKeyForAssessmentAuthoringPreview_returnsNull() {
        assertNull(service.getAnswerKeyForAssessmentAuthoringPreview(new HashMap<>()));
    }

    // ---------- removeAssessmentAnsKey ----------

    @Test
    void removeAssessmentAnsKey_mcqScaRemovesIsCorrectKey() {
        Map<String, Object> option = new HashMap<>();
        option.put(AssessmentUtilServiceImpl.IS_CORRECT, true);
        option.put(AssessmentUtilServiceImpl.OPTION_ID, "opt1");
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(option);

        Map<String, Object> question = new HashMap<>();
        question.put("questionId", "q1");
        question.put("questionType", AssessmentUtilServiceImpl.MCQ_SCA);
        question.put("options", options);

        Map<String, Object> content = new HashMap<>();
        content.put("questions", List.of(question));

        QuestionSet result = service.removeAssessmentAnsKey(content);

        assertEquals(1, result.getQuestions().size());
        assertFalse(result.getQuestions().get(0).getOptions().get(0).containsKey(AssessmentUtilServiceImpl.IS_CORRECT));
    }

    @Test
    void removeAssessmentAnsKey_nonMatchingTypeLeavesOptionsUnchanged() {
        Map<String, Object> option = new HashMap<>();
        option.put(AssessmentUtilServiceImpl.IS_CORRECT, true);
        option.put(AssessmentUtilServiceImpl.OPTION_ID, "opt1");
        List<Map<String, Object>> options = new ArrayList<>();
        options.add(option);

        Map<String, Object> question = new HashMap<>();
        question.put("questionId", "q1");
        question.put("questionType", "essay");
        question.put("options", options);

        Map<String, Object> content = new HashMap<>();
        content.put("questions", List.of(question));

        QuestionSet result = service.removeAssessmentAnsKey(content);

        assertTrue(result.getQuestions().get(0).getOptions().get(0).containsKey(AssessmentUtilServiceImpl.IS_CORRECT));
    }

    @Test
    void removeAssessmentAnsKey_nullOptionsSkipsRemovalGracefully() {
        Map<String, Object> question = new HashMap<>();
        question.put("questionId", "q1");
        question.put("questionType", AssessmentUtilServiceImpl.MTF);

        Map<String, Object> content = new HashMap<>();
        content.put("questions", List.of(question));

        QuestionSet result = service.removeAssessmentAnsKey(content);

        assertNull(result.getQuestions().get(0).getOptions());
    }
}
