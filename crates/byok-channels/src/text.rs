//! One text as several messages.

/// Each part has at most `max` UTF-16 units and something to read. That is never more than `max`
/// characters, whichever of the two a platform counts. It breaks after a line, else after a word.
pub(crate) fn split(text: &str, max: usize) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut rest = text.trim();
    while !rest.is_empty() {
        let mut units = 0;
        let end = rest.char_indices().find_map(|(at, letter)| {
            units += letter.len_utf16();
            (units > max).then_some(at)
        });
        let Some(end) = end else {
            parts.push(rest);
            break;
        };
        let fits = &rest[..end];
        let at = fits
            .rfind('\n')
            .or_else(|| fits.rfind(char::is_whitespace))
            .filter(|at| *at > 0)
            .unwrap_or(end);
        parts.push(rest[..at].trim_end());
        rest = rest[at..].trim_start_matches(['\n', '\r', ' ']);
    }
    parts
}
