use std::borrow::Cow;
use std::env;

use jiff::ZonedDateTime;

/// What every prompt states about where it runs, the main one and subagents'
/// alike, so none of them can drift out of step.
const ENVIRONMENT: &str =
    "Environment:\n- Working directory: {cwd}\n- Platform: {platform}\n- Date: {date}";

/// The override pins an executor workspace; without one, the process cwd
/// remains live between runs.
pub fn env_vars(cwd_override: Option<&str>) -> Vars {
    let cwd = cwd_override.map(str::to_owned).unwrap_or_else(|| {
        env::current_dir()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|_| ".".into())
    });
    let date = ZonedDateTime::now().strftime("%Y-%m-%d").to_string();
    let vars = Vars::new()
        .set("{cwd}", cwd)
        .set("{platform}", env::consts::OS)
        .set("{date}", date);
    let environment = vars.apply(ENVIRONMENT).into_owned();
    vars.set("{environment}", environment)
}

#[derive(Default, Clone)]
pub struct Vars(Vec<(&'static str, String)>);

impl Vars {
    pub fn new() -> Self {
        Self(Vec::new())
    }

    pub fn set(mut self, key: &'static str, val: impl Into<String>) -> Self {
        self.0.push((key, val.into()));
        self
    }

    pub fn apply<'a>(&self, s: &'a str) -> Cow<'a, str> {
        if self.0.is_empty() || !s.contains('{') {
            return Cow::Borrowed(s);
        }
        let mut out = String::with_capacity(s.len());
        let mut rest = s;
        while !rest.is_empty() {
            let next = self
                .0
                .iter()
                .filter_map(|(key, value)| rest.find(key).map(|at| (at, key.len(), value)))
                .min_by_key(|(at, _, _)| *at);
            let Some((at, len, value)) = next else {
                out.push_str(rest);
                break;
            };
            out.push_str(&rest[..at]);
            out.push_str(value);
            rest = &rest[at + len..];
        }
        Cow::Owned(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::Timestamp;
    use test_case::test_case;

    fn format_date(ts: Timestamp) -> String {
        ts.strftime("%Y-%m-%d").to_string()
    }

    #[test_case("{cwd} on {platform}", "/home on linux" ; "multiple_keys")]
    #[test_case("{x} and {x}", "42 and 42" ; "repeated_key")]
    #[test_case("no placeholders", "no placeholders" ; "no_placeholders")]
    fn apply(input: &str, expected: &str) {
        let vars = Vars::new()
            .set("{cwd}", "/home")
            .set("{platform}", "linux")
            .set("{x}", "42");
        assert_eq!(vars.apply(input).as_ref(), expected);
    }

    #[test_case(0,             "1970-01-01" ; "unix_epoch")]
    #[test_case(1_000_000_000, "2001-09-09" ; "billion_seconds")]
    #[test_case(1_740_700_800, "2025-02-28" ; "feb_28_non_leap")]
    #[test_case(1_709_164_800, "2024-02-29" ; "leap_day_2024")]
    fn format_date_cases(secs: i64, expected: &str) {
        let ts = Timestamp::from_second(secs).unwrap();
        assert_eq!(format_date(ts), expected);
    }

    #[test]
    fn env_override_pins_only_the_model_facing_cwd() {
        let vars = env_vars(Some("/executor/workspace"));
        assert_eq!(vars.apply("{cwd}"), "/executor/workspace");
        assert!(
            vars.apply("{environment}")
                .contains("Working directory: /executor/workspace")
        );
    }

    #[test]
    fn env_vars_includes_date() {
        let vars = env_vars(None);
        let result = vars.apply("{date}");
        assert_ne!(result.as_ref(), "{date}");
    }

    #[test]
    fn environment_is_filled_in_whole() {
        let environment = env_vars(None).apply("{environment}").into_owned();
        assert!(environment.starts_with("Environment:"), "{environment}");
        assert!(!environment.contains('{'), "{environment}");
    }

    #[test_case("/tmp/{platform}" ; "workspace")]
    #[test_case("{environment}" ; "placeholder_value")]
    fn values_are_not_expanded_again(cwd: &str) {
        let vars = env_vars(Some(cwd));
        assert_eq!(vars.apply("{cwd}"), cwd);
        assert!(vars.apply("{environment}").contains(cwd));
    }

    #[test]
    fn replacement_is_one_pass_and_key_order_does_not_matter() {
        let vars = Vars::new()
            .set("{first}", "{second}")
            .set("{second}", "expanded");
        assert_eq!(vars.apply("{first} {second}"), "{second} expanded");

        let reversed = Vars::new()
            .set("{second}", "expanded")
            .set("{first}", "{second}");
        assert_eq!(reversed.apply("{first} {second}"), "{second} expanded");
    }
}
