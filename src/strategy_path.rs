//! Strategy folder paths use '/' outside quoted names. Preserve the encoded
//! spelling in snapshots and tree keys so a literal slash never creates a parent.

use crate::MoonClientError::{self, InvalidStrategyFolders};

/// Decode a strategy path into folder names for display. The root has no names.
///
/// ```
/// use moonproto::split_strategy_path;
/// assert_eq!(split_strategy_path(r#""A/B"/"C""D""#).unwrap(), ["A/B", "C\"D"]);
/// assert_eq!(split_strategy_path("A/B").unwrap(), ["A", "B"]);
/// ```
pub fn split_strategy_path(path: &str) -> Result<Vec<String>, MoonClientError> {
    let mut names = Vec::new();
    visit(path, |_, name| names.push(name.replace("\"\"", "\"")))?;
    Ok(names)
}

/// Encode literal folder names for a strategy, folder tree or deletion.
/// The complete path, including quotes, must fit 255 UTF-8 bytes.
///
/// ```
/// use moonproto::join_strategy_path;
/// assert_eq!(join_strategy_path(["EMA / ORGANIC", "A\"B"]).unwrap(), r#""EMA / ORGANIC"/"A""B""#);
/// ```
pub fn join_strategy_path(names: impl IntoIterator<Item = impl AsRef<str>>) -> Result<String, MoonClientError> {
    let mut path = String::new();
    for name in names {
        let name = name.as_ref();
        check_name(name)?;
        if !path.is_empty() {
            path.push('/');
        }
        if name.contains(['/', '"']) {
            path.push('"');
            path.push_str(&name.replace('"', "\"\""));
            path.push('"');
        } else {
            path.push_str(name);
        }
    }
    check_length(&path)?;
    Ok(path)
}

fn check_length(path: &str) -> Result<(), MoonClientError> {
    if path.len() > usize::from(u8::MAX) {
        return Err(InvalidStrategyFolders("encoded path exceeds 255 UTF-8 bytes"));
    }
    Ok(())
}

fn check_name(name: &str) -> Result<(), MoonClientError> {
    if name.is_empty() || name.contains(['\r', '\n', '\0']) {
        return Err(InvalidStrategyFolders("empty folder name, line break or NUL"));
    }
    Ok(())
}

/// Visit each encoded parent path and the name inside its outer quotes.
/// Doubled quotes are decoded only for display, never for a dictionary key.
pub(crate) fn visit(path: &str, mut part: impl FnMut(&str, &str)) -> Result<(), MoonClientError> {
    check_length(path)?;
    if path.is_empty() {
        return Ok(());
    }
    let mut quoted = false;
    let mut start = 0;
    for raw in path.split(|c| {
        if c == '"' {
            quoted = !quoted;
        }
        c == '/' && !quoted
    }) {
        let name = if raw.contains('"') {
            let Some(inner) = raw.strip_prefix('"').and_then(|s| s.strip_suffix('"')) else {
                return Err(InvalidStrategyFolders("quote the entire folder name"));
            };
            if inner.split("\"\"").any(|s| s.contains('"')) {
                return Err(InvalidStrategyFolders("double quotes inside folder names"));
            }
            inner
        } else {
            raw
        };
        check_name(name)?;
        let end = start + raw.len();
        part(&path[..end], name);
        start = end + 1;
    }
    Ok(())
}

pub(crate) fn validate(path: &str) -> Result<(), MoonClientError> {
    visit(path, |_, _| {})
}

/// Check an outgoing folder tree, including paths of all retained strategies.
/// Pass encoded paths as they appear in `folder_paths()` and `StrategySnapshot::path`.
pub fn validate_strategy_folder_paths<'a>(paths: impl IntoIterator<Item = &'a str>) -> Result<(), MoonClientError> {
    let mut unique = std::collections::HashSet::new();
    for path in paths {
        visit(path, |prefix, _| {
            unique.insert(prefix.to_lowercase());
        })?;
    }
    // The root also occupies a dictionary entry when it contains strategies.
    if unique.len() >= usize::from(u16::MAX) {
        return Err(InvalidStrategyFolders("too many folder paths for the snapshot dictionary"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_round_trip_without_guessing_from_whitespace() {
        for (names, path) in [
            (vec![], ""),
            (vec!["A", "B"], "A/B"),
            (vec!["A/B"], r#""A/B""#),
            (vec!["A", " B"], "A/ B"),
            (vec!["EMA / ORGANIC", "A\"B"], r#""EMA / ORGANIC"/"A""B""#),
            (vec![" ", r"A\B", "C "], r" /A\B/C "),
            (vec!["/", "\"", "x\"/y"], r#""/"/""""/"x""/y""#),
        ] {
            assert_eq!(join_strategy_path(&names).unwrap(), path);
            assert_eq!(split_strategy_path(path).unwrap(), names);
        }
        for path in ["/", "/A", "A//B", "A/", "\"\"", "\"A", "A\"", "\"A\"B", "\"A\"B\"C\"", "A/\0B", "A\rB"] {
            assert!(split_strategy_path(path).is_err(), "{path:?}");
        }
        for name in ["", "a\nb", "a\0b"] {
            assert!(join_strategy_path([name]).is_err());
        }
    }

    #[test]
    fn path_limit_counts_encoded_utf8_and_escaped_quotes() {
        let name = format!("{}\"", "\u{e9}".repeat(124));
        let path = join_strategy_path(["AB", &name]).unwrap();
        assert_eq!(path.len(), 255);
        assert_eq!(split_strategy_path(&path).unwrap(), ["AB", &name]);
        assert!(join_strategy_path(["ABC", &name]).is_err());
        assert!(validate_strategy_folder_paths([format!("X{path}").as_str()]).is_err());
    }
}
