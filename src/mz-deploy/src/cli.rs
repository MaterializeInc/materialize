// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Command-line interface for mz-deploy.
//!
//! This module defines the CLI structure and shared types used across commands.
//!
//! ## Submodules
//!
//! - **[`commands`]** — One module per CLI subcommand (`stage`, `apply`, `compile`, etc.),
//!   each exposing a `run()` entry point.
//! - **[`executor`]** — Orchestrates the full command lifecycle: loads configuration,
//!   establishes database connections, and dispatches to the appropriate command module.
//! - **`error`** — [`CliError`] enum that unifies all user-facing errors with optional
//!   hints, re-exported at this level for convenience.
//!
//! ## Top-level Items
//!
//! - [`display_error`] — Renders a [`CliError`] to stderr with rustc-style colored
//!   formatting and hint messages.

pub mod commands;
mod error;
pub mod executor;
pub mod extended_help;
pub mod git;
pub mod progress;
mod render;

pub use error::{CliError, ColumnMismatch, ColumnShape};

/// Display a CLI error and exit with status code 1.
#[allow(clippy::print_stderr)]
pub fn display_error(error: &CliError) {
    eprint!("{}", format_error(error));
    std::process::exit(1);
}

/// Render a CLI error for the terminal.
///
/// For errors that carry source positions (parse, validation, typecheck),
/// emits rustc-style output with a caret under the offending token via
/// [`annotate_snippets`]. Other errors fall back to plain `Display`. The
/// optional [`CliError::hint`] is appended in either path.
fn format_error(error: &CliError) -> String {
    use owo_colors::{OwoColorize, Stream, Style};

    let plain = |message: &dyn std::fmt::Display| {
        let error_style = Style::new().bright_red().bold();
        format!(
            "{}: {}\n",
            "error".if_supports_color(Stream::Stderr, |t| error_style.style(t)),
            message
        )
    };

    let mut out = String::new();
    if let CliError::ProfilesFailed {
        failures,
        mismatches,
    } = error
    {
        for (rendered, profiles) in group_failures(failures) {
            let heading = format!("profile {}:", profiles.join(", "));
            out.push_str(&format!(
                "{}\n{}\n",
                heading.if_supports_color(Stream::Stderr, |t| t.bold()),
                rendered
            ));
        }
        for mismatch in mismatches {
            out.push_str(&plain(mismatch));
            out.push('\n');
        }
    }

    let positional = render::to_positional(error);
    if positional.is_empty() {
        out.push_str(&plain(error));
    } else {
        for pd in &positional {
            out.push_str(&render::render(pd));
            out.push('\n');
        }
    }

    if let Some(hint) = error.hint() {
        let eq_style = Style::new().bright_blue().bold();
        out.push_str(&format!(
            "  {} {}\n",
            "=".if_supports_color(Stream::Stderr, |t| eq_style.style(t)),
            format!("help: {}", hint).if_supports_color(Stream::Stderr, |t| t.bold())
        ));
    }
    out
}

/// Render each distinct failure once, with the profiles it occurs in. A mistake
/// in a file that every profile uses would otherwise repeat for each of them.
fn group_failures(failures: &[(String, CliError)]) -> Vec<(String, Vec<&str>)> {
    let mut groups: Vec<(String, Vec<&str>)> = Vec::new();
    for (profile, error) in failures {
        let rendered = format_error(error);
        match groups.iter_mut().find(|(text, _)| *text == rendered) {
            Some((_, profiles)) => profiles.push(profile),
            None => groups.push((rendered, vec![profile])),
        }
    }
    groups
}
