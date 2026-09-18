//! Help rendering: a runnable-examples footer shared by the `--help` flag and
//! the color-aware `help` subcommand.

use crate::cli::style::Style;
use clap::ColorChoice;
use clap::CommandFactory;

/// Plain examples footer shown by `shard --help`.
pub const EXAMPLES: &str = "\
shard download https://cdn.example.com/media.zip -o ~/Downloads --connections 16
shard download https://cdn.example.com/video.mp4 --limit 8M --eyecandy
shard list --json
shard status";

/// The same examples footer with the heading painted when color is enabled.
pub fn examples_block(style: &Style) -> String {
    let heading = style.paint("1;4", "Examples");
    format!("{heading}\n{EXAMPLES}")
}

/// Full top-level help honoring an explicit clap color choice. `StyledStr`'s
/// `Display` strips styling, so the colored form is taken through `ansi()`.
pub fn render_help(color_on: bool) -> String {
    let color_choice = if color_on {
        ColorChoice::Always
    } else {
        ColorChoice::Never
    };
    let command = crate::Cli::command();
    let styled = command.clone().color(color_choice).render_long_help();
    match color_on {
        true => styled.ansi().to_string(),
        false => styled.to_string(),
    }
}

/// Long help of one subcommand honoring an explicit clap color choice.
pub fn render_subcommand_help(command: &str, color_on: bool) -> Option<String> {
    let color_choice = if color_on {
        ColorChoice::Always
    } else {
        ColorChoice::Never
    };
    let mut full = crate::Cli::command();
    let sub = full.find_subcommand_mut(command)?;
    let styled = sub.clone().color(color_choice).render_long_help();
    Some(match color_on {
        true => styled.ansi().to_string(),
        false => styled.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn examples_render_plain_without_color() {
        let block = examples_block(&Style::new(false, true));
        assert!(block.contains("shard download https://"));
        assert!(!block.contains("\x1b["));
    }

    #[test]
    fn examples_render_with_ansi_when_color_on() {
        let block = examples_block(&Style::new(true, false));
        assert!(block.contains("\x1b[1;4mExamples\x1b[0m"));
    }

    #[test]
    fn long_help_carries_per_flag_examples() {
        let help = render_subcommand_help("download", false).unwrap();
        assert!(help.contains("--connections 16"));
        assert!(help.contains("--limit 8M"));
        assert!(help.contains("--eyecandy"));
    }

    #[test]
    fn colored_help_respects_the_color_choice() {
        let colored = render_help(true);
        let plain = render_help(false);
        assert!(colored.contains("\x1b["));
        assert!(!plain.contains("\x1b["));
    }
}
