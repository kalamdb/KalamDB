use std::io::{self, Write};

use crossterm::terminal;

struct CookedTerminalGuard {
    restore_raw_mode: bool,
}

impl CookedTerminalGuard {
    fn acquire() -> io::Result<Self> {
        let restore_raw_mode = terminal::is_raw_mode_enabled()?;
        if restore_raw_mode {
            terminal::disable_raw_mode()?;
        }

        Ok(Self { restore_raw_mode })
    }
}

impl Drop for CookedTerminalGuard {
    fn drop(&mut self) {
        if self.restore_raw_mode {
            let _ = terminal::enable_raw_mode();
        }
    }
}

pub fn prompt_line(prompt: &str) -> io::Result<String> {
    let _guard = CookedTerminalGuard::acquire()?;

    print!("{prompt}");
    io::stdout().flush()?;

    let mut input = String::new();
    let bytes = io::stdin().read_line(&mut input)?;
    finish_line_read(bytes, input)
}

/// Empty Enter is a blank answer. EOF is not: the prompt must not look like a
/// successful cancel that drops the user back at the shell with no error.
pub fn finish_line_read(bytes: usize, input: String) -> io::Result<String> {
    if bytes == 0 {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "input closed before a response"));
    }
    Ok(input.trim().to_string())
}

pub fn prompt_password(prompt: &str) -> io::Result<String> {
    let _guard = CookedTerminalGuard::acquire()?;
    rpassword::prompt_password(prompt)
}

#[cfg(test)]
mod tests {
    use super::finish_line_read;

    #[test]
    fn enter_submits_a_blank_answer() {
        assert_eq!(finish_line_read(1, "\n".to_string()).expect("enter"), "");
        assert_eq!(finish_line_read(5, "root\n".to_string()).expect("name"), "root");
    }

    #[test]
    fn eof_is_not_a_blank_answer() {
        let error = finish_line_read(0, String::new()).expect_err("eof");
        assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
    }
}
