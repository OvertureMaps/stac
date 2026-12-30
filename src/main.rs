use clap::Parser;
use tracing_subscriber::EnvFilter;

use overture_stac::Result;

mod cli;

use cli::Command;

/// Generate a STAC index for Overture Maps data from the public release bucket.
#[derive(Parser, Debug)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    if let Err(e) = run().await {
        // Display formatting (respects thiserror's #[error("…")]) — plus the source
        // chain when Context wraps something meaningful.
        eprintln!("Error: {e}");
        let mut src: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(&e);
        while let Some(s) = src {
            eprintln!("  Caused by: {s}");
            src = s.source();
        }
        std::process::exit(e.exit_code());
    }
}

async fn run() -> Result<()> {
    Cli::parse().command.run().await
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;
    use std::path::Path;

    use clap::{Arg, CommandFactory};

    use super::Cli;

    fn clean_help(text: Option<&clap::builder::StyledStr>) -> String {
        text.map(|s| s.to_string())
            .unwrap_or_default()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .replace('|', "\\|")
    }

    fn format_arg_spec(arg: &Arg) -> String {
        let value = arg
            .get_value_names()
            .and_then(|names| names.first().map(|n| n.as_str().to_string()))
            .unwrap_or_else(|| arg.get_id().as_str().to_ascii_uppercase());

        if arg.is_positional() {
            format!("`<{value}>`")
        } else if let Some(long) = arg.get_long() {
            if arg.get_action().takes_values() {
                format!("`--{long} <{value}>`")
            } else {
                format!("`--{long}`")
            }
        } else {
            format!("`{}`", arg.get_id())
        }
    }

    fn format_default(arg: &Arg) -> String {
        if !arg.get_action().takes_values() {
            return String::new();
        }
        let values: Vec<String> = arg
            .get_default_values()
            .iter()
            .map(|v| v.to_string_lossy().into_owned())
            .filter(|v| !v.is_empty())
            .map(|v| format!("`{}`", v.replace('|', "\\|")))
            .collect();
        values.join(", ")
    }

    fn render_cli_markdown() -> String {
        let mut root = Cli::command();
        root.build();

        let mut out = String::new();
        writeln!(out, "# CLI reference").unwrap();
        writeln!(out).unwrap();
        writeln!(
            out,
            "Generated from the `clap` definitions in `src/cli/`. Run `just cli-docs` to refresh."
        )
        .unwrap();
        writeln!(out).unwrap();
        writeln!(out, "| Subcommand | Summary |").unwrap();
        writeln!(out, "| --- | --- |").unwrap();
        for sub in root.get_subcommands().filter(|s| !s.is_hide_set()) {
            let name = sub.get_name();
            if name == "help" {
                continue;
            }
            let summary = clean_help(sub.get_about());
            writeln!(out, "| [`{name}`](#overture-stac-{name}) | {summary} |").unwrap();
        }

        for sub in root.get_subcommands().filter(|s| !s.is_hide_set()) {
            let name = sub.get_name();
            if name == "help" {
                continue;
            }
            let mut sub_cloned = sub.clone();
            let usage = sub_cloned.render_usage().to_string();
            let about = clean_help(sub.get_long_about().or_else(|| sub.get_about()));

            writeln!(out).unwrap();
            writeln!(out, "## `overture-stac {name}`").unwrap();
            writeln!(out).unwrap();
            writeln!(out, "{about}").unwrap();
            writeln!(out).unwrap();
            writeln!(out, "```text").unwrap();
            writeln!(out, "{}", usage.trim()).unwrap();
            writeln!(out, "```").unwrap();
            writeln!(out).unwrap();
            writeln!(out, "| Option | Default | Description |").unwrap();
            writeln!(out, "| --- | --- | --- |").unwrap();

            for arg in sub.get_arguments() {
                let id = arg.get_id().as_str();
                if arg.is_hide_set() || id == "help" || id == "version" {
                    continue;
                }
                let spec = format_arg_spec(arg);
                let default = format_default(arg);
                let desc = clean_help(arg.get_long_help().or_else(|| arg.get_help()));
                writeln!(out, "| {spec} | {default} | {desc} |").unwrap();
            }
        }

        out
    }

    #[test]
    fn cli_docs_are_up_to_date() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/cli.md");
        let rendered = render_cli_markdown();
        if std::env::var_os("UPDATE_CLI_DOCS").is_some() {
            std::fs::write(&path, &rendered).unwrap();
            return;
        }
        let current = std::fs::read_to_string(&path).unwrap_or_default();
        assert_eq!(
            current, rendered,
            "docs/cli.md is out of date with src/cli/. Run `just cli-docs` (or `UPDATE_CLI_DOCS=1 cargo test --bin overture-stac cli_docs_are_up_to_date`) to refresh."
        );
    }
}
