/// OpenLex v3.2 - 答案校验器
/// 
/// 无状态纯函数，负责校验玩家提交的答案并给出友好反馈。
/// 不依赖任何 I/O，可被 Wasm 直接调用。

use crate::models::{ValidateRequest, ValidateResult, QuizType};

/// 主校验入口
pub fn validate(req: &ValidateRequest, correct_answer: &str) -> ValidateResult {
    let normalized_user = normalize_answer(
        &req.user_answer,
        &req.lang_equivalents,
    );
    let normalized_correct = normalize_answer(
        correct_answer,
        &req.lang_equivalents,
    );

    let is_correct = match req.quiz_type {
        QuizType::MultipleChoice => normalized_user == normalized_correct,
        QuizType::Spelling => {
            // 拼写题：大小写不敏感 + 等价字符替换后完全匹配
            normalized_user.to_lowercase() == normalized_correct.to_lowercase()
        }
        QuizType::Cloze => {
            // 填空题：同拼写规则
            normalized_user.to_lowercase() == normalized_correct.to_lowercase()
        }
        QuizType::Inflection => {
            // 语法变形题：严格匹配
            normalized_user == normalized_correct
        }
    };

    let edit_distance = levenshtein(&normalized_user, &normalized_correct);

    ValidateResult {
        is_correct,
        correct_answer: correct_answer.to_string(),
        normalized_user_answer: normalized_user,
        edit_distance,
    }
}

/// 应用 language_equivalents 等价字符映射，规范化用户输入
/// 
/// 例：德语 'ss' → 'ß', 爱沙尼亚语 'o...' → 'õ'
/// 等价映射必须按 from_char 长度降序应用（避免短规则覆盖长规则）
fn normalize_answer(text: &str, equivalents: &[(String, String)]) -> String {
    let mut result = text.to_string();

    // 按 from_char 长度降序排序，确保长规则优先匹配
    let mut sorted_equivs: Vec<&(String, String)> = equivalents.iter().collect();
    sorted_equivs.sort_by(|a, b| b.0.len().cmp(&a.0.len()));

    for (from, to) in sorted_equivs {
        result = result.replace(from.as_str(), to.as_str());
    }
    result
}

/// Levenshtein 编辑距离（用于给出"接近正确"的友好反馈）
/// 按字符（Unicode scalar value）计算，支持非 ASCII 语言
fn levenshtein(a: &str, b: &str) -> usize {
    let a_chars: Vec<char> = a.chars().collect();
    let b_chars: Vec<char> = b.chars().collect();
    let m = a_chars.len();
    let n = b_chars.len();

    if m == 0 {
        return n;
    }
    if n == 0 {
        return m;
    }

    let mut dp = vec![vec![0usize; n + 1]; m + 1];
    for i in 0..=m {
        dp[i][0] = i;
    }
    for j in 0..=n {
        dp[0][j] = j;
    }
    for i in 1..=m {
        for j in 1..=n {
            let cost = if a_chars[i - 1] == b_chars[j - 1] { 0 } else { 1 };
            dp[i][j] = (dp[i - 1][j] + 1)
                .min(dp[i][j - 1] + 1)
                .min(dp[i - 1][j - 1] + cost);
        }
    }
    dp[m][n]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_levenshtein_basic() {
        assert_eq!(levenshtein("kitten", "sitting"), 3);
        assert_eq!(levenshtein("", "abc"), 3);
        assert_eq!(levenshtein("abc", "abc"), 0);
    }

    #[test]
    fn test_normalize_german_equivalents() {
        let equivs = vec![
            ("ss".to_string(), "ß".to_string()),
            ("oe".to_string(), "ö".to_string()),
        ];
        assert_eq!(normalize_answer("strasse", &equivs), "straße");
        assert_eq!(normalize_answer("groesse", &equivs), "grösse"); // oe → ö, ss not applied to remaining
    }

    #[test]
    fn test_validate_spelling_case_insensitive() {
        let req = ValidateRequest {
            quiz_type: QuizType::Spelling,
            word_id: 1,
            user_answer: "Dog".to_string(),
            lang_equivalents: vec![],
        };
        let result = validate(&req, "dog");
        assert!(result.is_correct);
        assert_eq!(result.edit_distance, 0);
    }
}
