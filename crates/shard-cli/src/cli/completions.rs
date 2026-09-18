//! Shell completion generation built on clap_complete.
//!
//! The public entry point, `generate`, renders a completion script for one
//! shell from the live command definition. Callers decide how to store or
//! execute the output; keeping the generator away from `main` makes it testable
//! without a real terminal.

use clap_complete as complete;
use std::io::Write;

/// The shells shard can emit completions for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shell {
    Bash,
    Fish,
    Zsh,
    Powershell,
}

impl Shell {
    /// Parse a `--shell` argument, matching `clap_complete`'s enum names.
    pub fn parse(name: &str) -> Option<Self> {
        Some(match name.to_ascii_lowercase().as_str() {
            "bash" => Shell::Bash,
            "fish" => Shell::Fish,
            "zsh" => Shell::Zsh,
            "powershell" | "pwsh" => Shell::Powershell,
            _ => return None,
        })
    }

    fn into_complete(self) -> complete::Shell {
        match self {
            Shell::Bash => complete::Shell::Bash,
            Shell::Fish => complete::Shell::Fish,
            Shell::Zsh => complete::Shell::Zsh,
            Shell::Powershell => complete::Shell::PowerShell,
        }
    }
}

/// Render the completion script for `shell` into `buf`.
///
/// The script is derived from the live `shard` command, so new subcommands and
/// flags appear in completions automatically whenever the CLI is rebuilt.
pub fn generate<W: Write>(out: &mut W, shell: Shell) -> std::io::Result<()> {
    let mut command = <crate::Cli as clap::CommandFactory>::command();
    let binary = "shard";
    complete::generate(shell.into_complete(), &mut command, binary, out);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_all_supported_shells() {
        assert_eq!(Shell::parse("bash"), Some(Shell::Bash));
        assert_eq!(Shell::parse("fish"), Some(Shell::Fish));
        assert_eq!(Shell::parse("zsh"), Some(Shell::Zsh));
        assert_eq!(Shell::parse("pwsh"), Some(Shell::Powershell));
        assert_eq!(Shell::parse("powershell"), Some(Shell::Powershell));
        assert_eq!(Shell::parse("tcsh"), None);
    }

    #[test]
    fn bash_completion_mentions_the_commands() {
        let mut out = Vec::new();
        generate(&mut out, Shell::Bash).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("shard"));
        assert!(text.contains("download"));
        assert!(text.contains("list"));
    }

    #[test]
    fn zsh_and_fish_also_render() {
        for shell in [Shell::Zsh, Shell::Fish] {
            let mut out = Vec::new();
            generate(&mut out, shell).unwrap();
            let text = String::from_utf8(out).unwrap();
            assert!(text.contains("download"), "missing download in {shell:?}");
        }
    }
}
