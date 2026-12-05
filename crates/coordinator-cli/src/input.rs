/*! Interactive input buffering; statement execution belongs to `script`, not this module. */

/** Raw text collected between terminal submissions. */
#[derive(Default)]
pub struct InputBuffer {
    sql: String,
}

impl InputBuffer {
    pub fn as_str(&self) -> &str {
        &self.sql
    }

    pub fn is_empty(&self) -> bool {
        self.sql.is_empty()
    }

    pub fn has_sql(&self) -> bool {
        !self.sql.trim().is_empty()
    }

    pub fn push(&mut self, line: &str) {
        self.sql.push_str(line);
    }

    #[cfg(test)]
    pub fn clear(&mut self) {
        self.sql.clear();
    }
}

/** Whether multiline input has its `;`, `\G`, or `\G;` terminator. */
pub fn terminated(sql: &str) -> bool {
    let end = sql.trim_end();
    end.ends_with(';') || end.ends_with("\\G")
}

/**
 * Remove a trailing backslash and its surrounding whitespace when it extends input.
 * Returns false and leaves the line intact when no extender is present.
 */
pub fn strip_extender(line: &mut String) -> bool {
    let end = line.trim_end();
    if !end.ends_with('\\') {
        return false;
    }
    let length = end.len() - 1;
    line.truncate(length);
    true
}
