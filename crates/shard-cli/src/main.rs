use crate::cli::style::{ColorChoice, Style};
use clap::{Parser, Subcommand, ValueEnum};
use shard_core::engine::{DownloadManager, DownloadOptions, RateLimiter};
use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::mpsc;

mod batch;
mod cli;
mod config;
mod daemon;
mod history;
mod registry;

#[derive(Parser)]
#[command(
    name = "shard",
    version,
    about = "Native concurrent HTTP range download engine",
    disable_help_subcommand = true
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
    #[arg(
        long,
        global = true,
        help = "emit machine-readable json on the list/status commands"
    )]
    json: bool,
}

#[derive(Subcommand)]
enum Command {
    Download {
        #[arg(help = "URL; when omitted, read from clipboard (wl-paste/xclip/xsel)")]
        url: Option<String>,
        #[arg(
            short,
            long,
            help = "number of concurrent workers (default: config or 8)",
            long_help = "number of concurrent workers (default: config or 8)\n\nExample: shard download <url> --connections 16"
        )]
        connections: Option<usize>,
        #[arg(
            short,
            long,
            help = "output path or directory (defaults to download dir)",
            long_help = "output path or directory (defaults to download dir)\n\nExample: shard download <url> -o ~/Downloads/setup.exe"
        )]
        output: Option<PathBuf>,
        #[arg(long, help = "chunk size in bytes (default: config or 8 MiB)")]
        chunk_size: Option<u64>,
        #[arg(long, help = "max attempts per chunk (default: config or 5)")]
        max_attempts: Option<u32>,
        #[arg(
            long,
            help = "max transfer rate in bytes per second, 0 = unlimited (default: config or 0)",
            long_help = "max transfer rate in bytes per second, 0 = unlimited (default: config or 0)\nAccepts suffixes K, M, G.\n\nExample: shard download <url> --limit 8M"
        )]
        limit: Option<u64>,
        #[arg(
            long,
            num_args = 0..=1,
            default_missing_value = "true",
            help = "prefer Nerd Font eyecandy over TTY-safe hash glyphs (overrides shard.conf)",
            long_help = "prefer Nerd Font eyecandy over TTY-safe hash glyphs (overrides shard.conf)\n\nExample: shard download <url> --eyecandy"
        )]
        eyecandy: Option<bool>,
        #[arg(long, value_enum, help = "colorize output (overrides shard.conf)")]
        color: Option<ColorArg>,
        #[arg(
            long = "daemon",
            conflicts_with = "inline",
            help = "attach to the running daemon; error if none is listening"
        )]
        via_daemon: bool,
        #[arg(long, help = "download inline even if a daemon is running")]
        inline: bool,
        #[arg(
            long,
            help = "proxy url for this download (overrides shard.conf proxy)"
        )]
        proxy: Option<String>,
        #[arg(
            long,
            value_name = "USER[:PASS]",
            help = "basic credentials for this download (overrides shard.conf auth_user/auth_password)"
        )]
        auth: Option<String>,
        #[arg(
            long = "mirror",
            value_name = "URL",
            help = "alternate url tried when the primary transfer fails; repeatable"
        )]
        mirrors: Vec<String>,
    },
    Config {
        #[command(subcommand)]
        action: ConfigAction,
    },
    List,
    Status {
        id: Option<String>,
    },
    Pause {
        id: String,
    },
    Resume {
        id: String,
    },
    Cancel {
        id: String,
    },
    History,
    Open {
        #[arg(
            value_name = "ID|URL",
            help = "open a finished download with the desktop opener"
        )]
        id_or_url: String,
    },
    Verify {
        #[arg(
            value_name = "ID|URL",
            help = "re-hash a finished download and compare against its stored manifest"
        )]
        id_or_url: String,
    },
    Redo {
        #[arg(value_name = "ID|URL")]
        id_or_url: String,
    },
    Daemon {
        #[arg(long, help = "extra verbose logging for the daemon startup sequence")]
        verbose: bool,
    },
    Batch {
        #[arg(
            value_name = "FILE",
            help = "batch list: one address per line, `> dest` pins a destination"
        )]
        file: PathBuf,
    },
    Help {
        /// Show help for a specific subcommand.
        command: Option<String>,
    },
    Resolve {
        #[arg(
            value_name = "URL",
            help = "show where a URL actually points after redirects"
        )]
        url: String,
    },
    Completions {
        #[arg(
            value_name = "SHELL",
            help = "shell to generate for: bash, fish, zsh or powershell",
            long_help = "shell to generate for: bash, fish, zsh or powershell\n\nExample: shard completions fish > ~/.config/fish/completions/shard.fish"
        )]
        shell: String,
    },
}

#[derive(Subcommand)]
enum ConfigAction {
    Show,
    Init,
    Set {
        #[arg(value_name = "KEY")]
        key: String,
        #[arg(value_name = "VALUE")]
        value: String,
    },
    Edit,
    Keys,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum ColorArg {
    Auto,
    Always,
    Never,
}

impl From<ColorArg> for ColorChoice {
    fn from(value: ColorArg) -> Self {
        match value {
            ColorArg::Auto => ColorChoice::Auto,
            ColorArg::Always => ColorChoice::Always,
            ColorArg::Never => ColorChoice::Never,
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    restore_sigpipe();
    let cli = Cli::parse();
    run(cli).await
}

/// Rust ignores SIGPIPE, so a closed reader (`shard list | head`) turns the
/// next print into a panic. Restore the default disposition and exit quietly
/// like every other CLI tool.
#[cfg(unix)]
fn restore_sigpipe() {
    // SAFETY: setting a signal disposition to the default is async-signal safe
    // and touches no Rust memory.
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }
}

#[cfg(not(unix))]
fn restore_sigpipe() {}

async fn run(cli: Cli) -> anyhow::Result<()> {
    let json_output = cli.json;
    match cli.command {
        Command::Config { action } => match action {
            ConfigAction::Show => show_config()?,
            ConfigAction::Init => config::Config::init()?,
            ConfigAction::Set { key, value } => config::Config::set(&key, &value)?,
            ConfigAction::Edit => config::Config::edit()?,
            ConfigAction::Keys => {
                for key in config::Config::keys() {
                    println!("{key}");
                }
            }
        },
        Command::Download {
            url,
            connections,
            output,
            chunk_size,
            max_attempts,
            limit,
            eyecandy,
            color,
            via_daemon,
            inline,
            proxy,
            auth,
            mirrors: mirror_flags,
        } => {
            let url = match url {
                Some(url) => url,
                None => clipboard_url()?,
            };
            if !inline {
                let dest = output
                    .as_ref()
                    .map(|path| path.to_string_lossy().into_owned());
                let conn = connections.map(|value| value as u32);
                match daemon::attach_download(&url, dest.as_deref(), conn, limit).await? {
                    daemon::Attach::Started(id) => {
                        println!("started {id} in the daemon");
                        println!("  watch via: shard status {id}");
                        return Ok(());
                    }
                    daemon::Attach::Unreachable if !via_daemon => {
                        eprintln!(
                            "shard: no daemon running, downloading inline (use --daemon to force)"
                        );
                    }
                    daemon::Attach::Unreachable => {
                        anyhow::bail!(
                            "daemon requested (--daemon) but not listening on {}",
                            daemon::control_socket_path().display()
                        );
                    }
                }
            }
            let style = resolve_style(eyecandy, color.map(Into::into))?;
            let conf = config::Config::load()?;
            let (dest_path, routing) = if let Some(output) = output {
                (output, None)
            } else {
                let base = expand_tilde(&conf.download.download_dir);
                (
                    base.clone(),
                    Some(shard_core::engine::FiletypeRouting {
                        dirs: [
                            ("video", conf.filetype.video.as_str()),
                            ("image", conf.filetype.image.as_str()),
                            ("audio", conf.filetype.audio.as_str()),
                            ("archive", conf.filetype.archive.as_str()),
                            ("document", conf.filetype.document.as_str()),
                            ("other", conf.filetype.other.as_str()),
                        ]
                        .into_iter()
                        .map(|(category, leaf)| (category.to_string(), leaf.to_string()))
                        .collect(),
                        other: conf.filetype.other.clone(),
                    }),
                )
            };
            let mut mirrors = conf.download.mirrors.clone();
            mirrors.extend(mirror_flags.iter().cloned());
            let opts = DownloadOptions {
                url,
                dest_path,
                chunk_size: chunk_size.unwrap_or(conf.download.chunk_size),
                connections: connections.unwrap_or(conf.download.connections),
                max_attempts: max_attempts.unwrap_or(conf.download.max_attempts),
                retry_base_delay: Duration::from_millis(conf.download.retry_base_ms),
                retry_max_delay: Duration::from_millis(conf.download.retry_max_ms),
                checkpoint_interval: Duration::from_millis(conf.download.checkpoint_ms),
                resume: conf.download.resume,
                routing,
                rate_limit_bytes_per_sec: limit.unwrap_or(conf.download.rate_limit),
                global_limiter: (conf.download.global_rate_limit > 0)
                    .then(|| RateLimiter::new(conf.download.global_rate_limit)),
                auth: resolve_auth(auth.as_deref(), &conf),
                cookies: Vec::new(),
                proxy: proxy.clone().or_else(|| non_empty(&conf.download.proxy)),
                mirrors,
                headers: Vec::new(),
            };
            run_download_cli(opts, style, None).await?;
        }
        Command::List => live_list_cli(json_output).await?,
        Command::Status { id } => status_cli(id.as_deref(), json_output).await?,
        Command::Pause { id } => match daemon::control(&id, daemon::DaemonControl::Pause).await? {
            Some(shard_rpc::Response::Ack { .. }) => println!("paused {id}"),
            Some(shard_rpc::Response::Error { .. }) => {
                send_control(&id, crate::cli::control::ControlCommand::Pause)?;
                println!("paused {id}");
            }
            Some(other) => anyhow::bail!("unexpected daemon reply: {other:?}"),
            None => {
                send_control(&id, crate::cli::control::ControlCommand::Pause)?;
                println!("paused {id}");
            }
        },
        Command::Cancel { id } => {
            match daemon::control(&id, daemon::DaemonControl::Cancel).await? {
                Some(shard_rpc::Response::Ack { .. }) => println!("cancelled {id}"),
                Some(shard_rpc::Response::Error { .. }) => {
                    send_control(&id, crate::cli::control::ControlCommand::Cancel)?;
                    println!("cancelled {id}");
                }
                Some(other) => anyhow::bail!("unexpected daemon reply: {other:?}"),
                None => {
                    send_control(&id, crate::cli::control::ControlCommand::Cancel)?;
                    println!("cancelled {id}");
                }
            }
        }
        Command::Resume { id } => {
            match daemon::control(&id, daemon::DaemonControl::Resume).await? {
                Some(shard_rpc::Response::Ack { .. }) => println!("resumed {id}"),
                Some(shard_rpc::Response::Error { code, .. }) if code == "not_running" => {
                    daemon_reattach(&id).await?;
                }
                Some(shard_rpc::Response::Error { .. }) | None => resume_cli(&id).await?,
                Some(other) => anyhow::bail!("unexpected daemon reply: {other:?}"),
            }
        }
        Command::History => history_cli()?,
        Command::Redo { id_or_url } => redo_cli(&id_or_url).await?,
        Command::Open { id_or_url } => open_cli(&id_or_url)?,
        Command::Verify { id_or_url } => verify_cli(&id_or_url)?,
        Command::Completions { shell } => completions_cli(&shell)?,
        Command::Daemon { verbose } => {
            let _ = verbose;
            daemon::run().await?;
        }
        Command::Batch { file } => batch_cli(&file).await?,
        Command::Help { command } => {
            let conf = config::Config::load()?;
            let color_on = conf
                .style
                .color
                .resolves_to(std::io::stdout().is_terminal());
            match command {
                Some(name) => match crate::cli::help::render_subcommand_help(&name, color_on) {
                    Some(text) => print!("{text}"),
                    None => anyhow::bail!("unknown subcommand: {name}"),
                },
                None => {
                    let text = crate::cli::help::render_help(color_on);
                    print!("{text}");
                    let style = crate::cli::style::Style::new(color_on, conf.style.prefer_eyecandy);
                    print!("\n{}", crate::cli::help::examples_block(&style));
                }
            }
        }
        Command::Resolve { url } => resolve_cli(&url).await?,
    }
    Ok(())
}

async fn batch_cli(file: &std::path::Path) -> anyhow::Result<()> {
    let source = std::fs::read_to_string(file)
        .map_err(|err| anyhow::anyhow!("cannot read {}: {err}", file.display()))?;
    let list = batch::parse(&source);
    for warning in &list.warnings {
        eprintln!("shard: {warning}");
    }
    if list.entries.is_empty() {
        eprintln!("shard: no downloads parsed from {}", file.display());
        return Ok(());
    }
    let conf = config::Config::load()?;
    let style = resolve_style(None, None)?;
    let global = (conf.download.global_rate_limit > 0)
        .then(|| RateLimiter::new(conf.download.global_rate_limit));
    let mut failed = 0u32;
    for (idx, entry) in list.entries.iter().enumerate() {
        let dest_path = match &entry.dest {
            Some(path) => path.clone(),
            None => {
                let base = std::path::PathBuf::from(conf.download.download_dir.clone());
                base.join(
                    entry
                        .address
                        .trim_end_matches(['/', '?'])
                        .rsplit('/')
                        .next()
                        .filter(|leaf| !leaf.is_empty())
                        .unwrap_or("download.bin"),
                )
            }
        };
        let opts = DownloadOptions {
            url: entry.address.clone(),
            dest_path: dest_path.clone(),
            connections: conf.download.connections,
            chunk_size: conf.download.chunk_size,
            max_attempts: conf.download.max_attempts,
            retry_base_delay: Duration::from_millis(conf.download.retry_base_ms),
            retry_max_delay: Duration::from_millis(conf.download.retry_max_ms),
            checkpoint_interval: Duration::from_millis(conf.download.checkpoint_ms),
            resume: conf.download.resume,
            routing: None,
            rate_limit_bytes_per_sec: conf.download.rate_limit,
            global_limiter: global.clone(),
            auth: resolve_auth(None, &conf),
            cookies: Vec::new(),
            proxy: non_empty(&conf.download.proxy),
            mirrors: conf.download.mirrors.clone(),
            headers: Vec::new(),
        };
        println!(
            "[{}/{}] {} -> {}",
            idx + 1,
            list.entries.len(),
            entry.address,
            dest_path.display()
        );
        if let Err(err) = run_download_cli(opts, style, None).await {
            failed += 1;
            eprintln!("shard: entry {} failed: {err}", idx + 1);
        }
    }
    if failed > 0 {
        anyhow::bail!("{failed} of {} downloads failed", list.entries.len());
    }
    Ok(())
}

async fn resolve_cli(url: &str) -> anyhow::Result<()> {
    let socket = daemon::control_socket_path();
    let mut client = shard_socket::Client::connect(&socket)
        .await
        .map_err(|err| {
            anyhow::anyhow!(
                "no daemon on {} ({}); start `shard daemon` first",
                socket.display(),
                err
            )
        })?;
    match client
        .request(&shard_rpc::Request::Resolve {
            url: url.to_string(),
        })
        .await?
    {
        shard_rpc::Response::Resolved {
            original,
            resolved_url,
            content_length,
        } => {
            println!("{original}");
            println!("  -> {resolved_url} ({content_length} bytes)");
            Ok(())
        }
        shard_rpc::Response::Error { code, message } => {
            anyhow::bail!("daemon refused to resolve ({code}): {message}")
        }
        _ => anyhow::bail!("daemon returned an unexpected response"),
    }
}

async fn resume_cli(id: &str) -> anyhow::Result<()> {
    let store = registry::Registry::load();
    let entry = store
        .by_id_or_url(id)
        .ok_or_else(|| anyhow::anyhow!("no download matches {id:?}"))?;
    let socket = registry::socket_path(&entry.id);
    if let Some(reply) = crate::cli::control::probe(&socket) {
        if reply == "cancelled" {
            println!(
                "{} is already cancelled; use `shard resume` later to relaunch",
                entry.id
            );
            return Ok(());
        }
        crate::cli::control::send(&socket, crate::cli::control::ControlCommand::Resume)?;
        println!("resumed {} (live process says: {reply})", entry.id);
        return Ok(());
    }
    let conf = config::Config::load()?;
    let dest = entry
        .final_dest
        .clone()
        .unwrap_or_else(|| entry.dest.clone());
    let opts = DownloadOptions {
        url: entry.url.clone(),
        dest_path: dest,
        chunk_size: conf.download.chunk_size,
        connections: conf.download.connections,
        max_attempts: conf.download.max_attempts,
        retry_base_delay: Duration::from_millis(conf.download.retry_base_ms),
        retry_max_delay: Duration::from_millis(conf.download.retry_max_ms),
        checkpoint_interval: Duration::from_millis(conf.download.checkpoint_ms),
        resume: true,
        routing: None,
        rate_limit_bytes_per_sec: 0,
        global_limiter: (conf.download.global_rate_limit > 0)
            .then(|| RateLimiter::new(conf.download.global_rate_limit)),
        auth: resolve_auth(None, &conf),
        cookies: Vec::new(),
        proxy: non_empty(&conf.download.proxy),
        mirrors: conf.download.mirrors.clone(),
        headers: Vec::new(),
    };
    println!(
        "relaunching {} (partial data resumes via sidecar)",
        entry.id
    );
    run_download_cli(opts, Style::new(false, false), Some(entry.id.clone())).await
}

fn send_control(id: &str, command: crate::cli::control::ControlCommand) -> anyhow::Result<()> {
    let store = registry::Registry::load();
    let entry = store
        .by_id_or_url(id)
        .ok_or_else(|| anyhow::anyhow!("no download matches {id:?}"))?;
    let socket = registry::socket_path(&entry.id);
    crate::cli::control::send(&socket, command)?;
    Ok(())
}

async fn list_cli(json_output: bool) -> anyhow::Result<()> {
    // A running daemon is authoritative: the registry on disk lags behind
    // control actions such as pause until the transfer ends.
    if let Some(downloads) = daemon::live_downloads().await? {
        let rows: Vec<crate::cli::format::LiveRow> = downloads
            .iter()
            .rev()
            .map(crate::cli::format::live_row)
            .collect();
        if json_output {
            crate::cli::format::print_json(&rows)?;
            return Ok(());
        }
        println!("{:<22} {:<11} {:<12} DEST", "ID", "STATUS", "LIVE");
        for row in rows {
            println!(
                "{:<22} {:<11} {:<12} {}",
                row.id, row.status, row.live, row.dest
            );
        }
        return Ok(());
    }
    let store = registry::Registry::load();
    if store.entries.is_empty() {
        println!("no downloads registered yet");
        return Ok(());
    }
    let rows: Vec<crate::cli::format::RegistryRow> = store
        .entries
        .iter()
        .rev()
        .map(crate::cli::format::registry_row)
        .collect();
    if json_output {
        crate::cli::format::print_json(&rows)?;
        return Ok(());
    }
    println!("{:<22} {:<11} {:<7} DEST", "ID", "STATUS", "LIVE");
    for row in rows {
        println!(
            "{:<22} {:<11} {:<7} {}",
            row.id, row.status, row.live, row.dest
        );
    }
    Ok(())
}

async fn live_list_cli(json_output: bool) -> anyhow::Result<()> {
    // Live tty view with progress is only meaningful on a terminal, off the
    // registry disk path; otherwise keep the static table/json output.
    if json_output || !std::io::stdout().is_terminal() {
        return list_cli(json_output).await;
    }
    let style = resolve_style(None, None)?;
    if crate::cli::live::run_live_list(style).await? {
        return Ok(());
    }
    list_cli(false).await
}

async fn status_cli(id: Option<&str>, json_output: bool) -> anyhow::Result<()> {
    // Prefer the daemon's live view: it knows about paused transfers and
    // current byte counts that the registry does not record.
    if let Some(downloads) = daemon::live_downloads().await? {
        let found = match id {
            Some(needle) => downloads
                .iter()
                .rev()
                .find(|download| download.id == needle || download.url == needle),
            None => downloads.iter().rev().find(|download| {
                matches!(
                    download.status,
                    shard_rpc::DownloadStatus::Downloading | shard_rpc::DownloadStatus::Paused
                )
            }),
        };
        if let Some(info) = found {
            if json_output {
                crate::cli::format::print_json(info)?;
                return Ok(());
            }
            println!("id:       {}", info.id);
            println!("url:      {}", info.url);
            println!("filename: {}", info.filename);
            println!("dest:     {}", info.dest);
            if !info.path.is_empty() {
                println!("path:     {}", info.path);
            }
            if let Some(mime) = &info.mime {
                println!("mime:     {mime}");
            }
            println!("status:   {:?}", info.status);
            println!("bytes:    {} / {}", info.done_bytes, info.size);
            if info.speed > 0 {
                println!("speed:    {}/s", info.speed);
            }
            if let Some(eta) = info.eta {
                println!("eta:      {eta}s");
            }
            return Ok(());
        }
        if id.is_none() {
            println!("no active downloads; use `shard list` to see history");
            return Ok(());
        }
    }
    let store = registry::Registry::load();
    let needle = match id {
        Some(id) => id.to_string(),
        None => {
            let active = store.active().last().map(|entry| entry.id.clone());
            match active {
                Some(id) => id,
                None => {
                    println!("no active downloads; use `shard list` to see history");
                    return Ok(());
                }
            }
        }
    };
    let entry = store
        .by_id_or_url(&needle)
        .ok_or_else(|| anyhow::anyhow!("no download matches {needle:?}"))?;
    if json_output {
        crate::cli::format::print_json(&crate::cli::format::status_view(entry))?;
        return Ok(());
    }
    println!("id:       {}", entry.id);
    println!("url:      {}", entry.url);
    println!(
        "dest:     {}",
        entry.final_dest.as_ref().unwrap_or(&entry.dest).display()
    );
    let live = match crate::cli::control::probe(&registry::socket_path(&entry.id)) {
        Some(reply) => format!("running ({reply})"),
        None => "not running".to_string(),
    };
    println!("status:   {} ({live})", entry.status);
    println!("pid:      {}", entry.pid);
    println!("started:  {}", entry.started_at);
    println!("updated:  {}", entry.updated_at);
    if entry.status != registry::EntryStatus::Completed {
        println!(
            "hint:     `shard resume {}` to continue where it left off",
            entry.id
        );
    }
    Ok(())
}

/// Re-request a daemon-known download after a restart: the daemon owns no
/// controller for it any more, so it resumes from the sidecar under a new id.
async fn daemon_reattach(id: &str) -> anyhow::Result<()> {
    let store = registry::Registry::load();
    let entry = store
        .by_id_or_url(id)
        .ok_or_else(|| anyhow::anyhow!("no download matches {id:?}"))?;
    let dest = entry
        .final_dest
        .clone()
        .unwrap_or_else(|| entry.dest.clone());
    match daemon::attach_download(&entry.url, Some(&dest.to_string_lossy()), None, None).await? {
        daemon::Attach::Started(new_id) => {
            println!("resumed {} in the daemon as {new_id}", entry.id);
            Ok(())
        }
        daemon::Attach::Unreachable => resume_cli(id).await,
    }
}

async fn run_download_cli(
    opts: DownloadOptions,
    style: Style,
    reuse_id: Option<String>,
) -> anyhow::Result<()> {
    let id = match reuse_id {
        Some(id) => id,
        None => registry::new_id(),
    };
    let socket = registry::socket_path(&id);
    let mut store = registry::Registry::load();
    let entry = registry::Entry {
        id: id.clone(),
        url: opts.url.clone(),
        dest: opts.dest_path.clone(),
        final_dest: None,
        status: registry::EntryStatus::Downloading,
        pid: std::process::id(),
        started_at: registry::iso_now(),
        updated_at: registry::iso_now(),
        size: 0,
        downloaded: 0,
        sha256: None,
        error: None,
    };
    store.add(&entry)?;
    let history_store = history::History::open()?;
    history_store.record(&history::HistoryEntry {
        id: id.clone(),
        url: opts.url.clone(),
        final_url: None,
        dest: opts.dest_path.clone(),
        status: registry::EntryStatus::Downloading,
        size: 0,
        sha256: None,
        started_at: registry::iso_now(),
        updated_at: registry::iso_now(),
    })?;
    println!("download {id} -> {}", opts.dest_path.display());
    println!("  control via: shard status|pause|resume|cancel {id}");
    let manager = DownloadManager::new()?;
    let (progress_tx, progress_rx) = mpsc::channel(1024);
    let (key_tx, key_rx) = mpsc::channel(64);
    let mut handle = manager.start(&opts, Some(progress_tx))?;
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let serve_socket = socket.clone();
    let serve_controller = handle.controller.clone();
    let socket_task = tokio::spawn(async move {
        let _ =
            shard_core::engine::sockets::serve(&serve_socket, serve_controller, shutdown_rx).await;
    });
    let renderer = if let Some(keys) = crate::cli::keys::spawn_key_listener(key_tx.clone()) {
        let renderer = tokio::spawn(crate::cli::render::run_progress_renderer(
            progress_rx,
            key_rx,
            style,
            opts.connections,
        ));
        Some((renderer, keys))
    } else {
        None
    };

    let outcome = match handle.wait().await {
        Ok(outcome) => outcome,
        Err(err) => {
            drop(key_tx);
            let _ = store.update(&id, |entry| entry.status = registry::EntryStatus::Failed);
            let _ = history_store.record(&history::HistoryEntry {
                id: id.clone(),
                url: opts.url.clone(),
                final_url: None,
                dest: opts.dest_path.clone(),
                status: registry::EntryStatus::Failed,
                size: 0,
                sha256: None,
                started_at: registry::iso_now(),
                updated_at: registry::iso_now(),
            });
            shutdown_tx.send(true).ok();
            drop(socket_task);
            crate::cli::notify::download_failed(&opts.url, &format!("{err}"));
            return Err(anyhow::anyhow!("{err}"));
        }
    };
    shutdown_tx.send(true).ok();
    drop(socket_task);
    let (renderer, keys) = match renderer {
        Some((renderer, keys)) => (Some(renderer), Some(keys)),
        None => (None, None),
    };
    drop(key_tx);
    if let Some(renderer) = renderer {
        let _ = renderer.await;
    }
    if let Some(keys) = keys {
        let _ = keys.await;
    }
    let status = if outcome.status == shard_core::engine::OutcomeStatus::Cancelled {
        registry::EntryStatus::Cancelled
    } else {
        registry::EntryStatus::Completed
    };
    store.update(&id, |entry| {
        entry.status = status;
        entry.final_dest = Some(outcome.dest_path.clone());
        entry.dest = outcome.dest_path.clone();
    })?;
    let final_url = outcome.final_url.clone();
    let sha256 = outcome.sha256.clone();
    let size = outcome.size;
    let final_dest = outcome.dest_path.clone();
    history_store.record(&history::HistoryEntry {
        id: id.clone(),
        url: opts.url.clone(),
        final_url: Some(final_url),
        dest: final_dest,
        status,
        size,
        sha256: Some(sha256),
        started_at: registry::iso_now(),
        updated_at: registry::iso_now(),
    })?;
    println!();
    println!(
        "saved {} bytes -> {}",
        outcome.size,
        outcome.dest_path.display()
    );
    if !outcome.sha256.is_empty() {
        println!("sha256 {}", outcome.sha256);
    }
    crate::cli::notify::download_finished(&outcome);
    Ok(())
}

fn history_cli() -> anyhow::Result<()> {
    let history = history::History::open()?;
    let rows = history.list()?;
    if rows.is_empty() {
        println!("no downloads in history yet");
        return Ok(());
    }
    println!(
        "{:<22} {:<11} {:<10} {:<64} SRC",
        "ID", "STATUS", "SIZE", "DEST"
    );
    for row in rows {
        let exists = if row.dest.exists() { "on-disk" } else { "gone" };
        let size = if row.size > 0 {
            let (_size, unit) = humansize(row.size);
            format!("{_size} {unit}")
        } else {
            "-".to_string()
        };
        println!(
            "{:<22} {:<11} {:<10} {:<64} {exists}",
            row.id,
            row.status,
            size,
            row.dest.display()
        );
    }
    Ok(())
}

fn humansize(bytes: u64) -> (f64, &'static str) {
    const UNITS: [&str; 6] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    (value, UNITS[unit])
}

async fn redo_cli(id_or_url: &str) -> anyhow::Result<()> {
    let history = history::History::open()?;
    let row = history
        .by_id_or_url(id_or_url)?
        .ok_or_else(|| anyhow::anyhow!("no download in history matches {id_or_url:?}"))?;
    let style = resolve_style(None, None)?;
    let conf = config::Config::load()?;
    let opts = DownloadOptions {
        url: row.url.clone(),
        dest_path: row.dest.clone(),
        connections: conf.download.connections,
        chunk_size: conf.download.chunk_size,
        max_attempts: conf.download.max_attempts,
        retry_base_delay: Duration::from_millis(conf.download.retry_base_ms),
        retry_max_delay: Duration::from_millis(conf.download.retry_max_ms),
        checkpoint_interval: Duration::from_millis(conf.download.checkpoint_ms),
        resume: conf.download.resume,
        routing: None,
        rate_limit_bytes_per_sec: 0,
        global_limiter: (conf.download.global_rate_limit > 0)
            .then(|| RateLimiter::new(conf.download.global_rate_limit)),
        auth: resolve_auth(None, &conf),
        cookies: Vec::new(),
        proxy: non_empty(&conf.download.proxy),
        mirrors: conf.download.mirrors.clone(),
        headers: Vec::new(),
    };
    run_download_cli(opts, style, Some(row.id.clone())).await
}

fn finished_path(entry: &registry::Entry) -> PathBuf {
    entry
        .final_dest
        .clone()
        .unwrap_or_else(|| entry.dest.clone())
}

/// `shard open <id|url>`: hand the finished file to the desktop opener.
fn open_cli(id_or_url: &str) -> anyhow::Result<()> {
    let store = registry::Registry::load();
    let entry = store
        .by_id_or_url(id_or_url)
        .ok_or_else(|| anyhow::anyhow!("no download matches {id_or_url:?}"))?;
    let path = finished_path(entry);
    if !path.exists() {
        anyhow::bail!("download target does not exist: {}", path.display());
    }
    let status = std::process::Command::new("xdg-open").arg(&path).status()?;
    if !status.success() {
        anyhow::bail!("xdg-open exited with {status}");
    }
    Ok(())
}

/// `shard verify <id|url>`: re-hash the finished file and compare it against
/// the sha256 recorded in the sidecar manifest.
fn verify_cli(id_or_url: &str) -> anyhow::Result<()> {
    let store = registry::Registry::load();
    let entry = store
        .by_id_or_url(id_or_url)
        .ok_or_else(|| anyhow::anyhow!("no download matches {id_or_url:?}"))?;
    let path = finished_path(entry);
    verify_payload(&path)
}

/// Re-hash `path` and report whether it matches the manifest's recorded hash.
fn verify_payload(path: &Path) -> anyhow::Result<()> {
    let manifest = shard_core::engine::manifest::Manifest::load(path)?
        .ok_or_else(|| anyhow::anyhow!("no sidecar manifest for {}", path.display()))?;
    let stored = manifest
        .integrity
        .sha256
        .ok_or_else(|| anyhow::anyhow!("the manifest records no integrity hash"))?;
    let actual = hash_file_hex(path)?;
    if actual == stored {
        println!("verify ok: {} ({})", path.display(), &actual[..16]);
        Ok(())
    } else {
        anyhow::bail!(
            "verify failed: manifest has {} but the file hashes to {}",
            &stored[..16],
            &actual[..16]
        )
    }
}

fn hash_file_hex(path: &Path) -> std::io::Result<String> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)?;
    let mut hasher = shard_core::engine::verify::Sha256Hasher::new();
    let mut buffer = vec![0u8; 256 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hasher.finish_hex())
}

/// `shard completions <shell>`: render a completion script to stdout.
fn completions_cli(name: &str) -> anyhow::Result<()> {
    use std::io::Write;
    let shell = crate::cli::completions::Shell::parse(name).ok_or_else(|| {
        anyhow::anyhow!("unsupported shell {name:?}; use bash, fish, zsh or powershell")
    })?;
    let mut stdout = std::io::stdout().lock();
    crate::cli::completions::generate(&mut stdout, shell)?;
    stdout.flush()?;
    Ok(())
}

fn clipboard_url() -> anyhow::Result<String> {
    let candidates = [
        ("wl-paste", &["wl-paste", "--no-newline"][..]),
        ("xclip", &["xclip", "-selection", "clipboard", "-o"][..]),
        ("xsel", &["xsel", "--clipboard", "--output"][..]),
    ];
    for (name, args) in candidates {
        let Ok(output) = std::process::Command::new(name).args(args).output() else {
            continue;
        };
        if !output.status.success() {
            continue;
        }
        let text = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if is_http_url(&text) {
            return Ok(text);
        }
        return Err(anyhow::anyhow!(
            "clipboard ({name}) does not contain a URL: {text:?}"
        ));
    }
    Err(anyhow::anyhow!(
        "no clipboard tool found (tried wl-paste, xclip, xsel) and no URL given"
    ))
}

fn is_http_url(text: &str) -> bool {
    text.starts_with("http://") || text.starts_with("https://")
}

fn expand_tilde(path: &str) -> PathBuf {
    let Some(rest) = path.strip_prefix('~') else {
        return PathBuf::from(path);
    };
    let home = std::env::var_os("HOME").unwrap_or_default();
    PathBuf::from(home).join(rest.trim_start_matches(['/', '\\']))
}

fn resolve_auth(
    flag: Option<&str>,
    conf: &config::Config,
) -> Option<shard_core::engine::http::BasicAuth> {
    if let Some(value) = flag {
        let (user, pass) = value.split_once(':').unwrap_or((value, ""));
        return Some(shard_core::engine::http::BasicAuth {
            username: user.to_string(),
            password: pass.to_string(),
        });
    }
    let user = &conf.download.auth_user;
    if user.is_empty() {
        return None;
    }
    Some(shard_core::engine::http::BasicAuth {
        username: user.clone(),
        password: conf.download.auth_password.clone(),
    })
}

fn non_empty(s: &str) -> Option<String> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn resolve_style(
    eyecandy_flag: Option<bool>,
    color_flag: Option<ColorChoice>,
) -> anyhow::Result<Style> {
    let is_tty = std::io::stdout().is_terminal();
    let conf = config::Config::load()?;
    let eyecandy = eyecandy_flag
        .or(Some(conf.style.prefer_eyecandy))
        .unwrap_or(false);
    let color_on = color_flag
        .or(Some(conf.style.color))
        .map(|choice| choice.resolves_to(is_tty))
        .unwrap_or(is_tty);
    Ok(Style::new(color_on, eyecandy))
}

fn show_config() -> anyhow::Result<()> {
    let path = config::config_path();
    let exists = path.exists();
    println!("config file: {}", path.display());
    if !exists {
        println!("  (not present - using defaults)");
    }
    let conf = config::Config::load()?;
    let is_tty = std::io::stdout().is_terminal();
    let color_on = conf.style.color.resolves_to(is_tty);
    println!(
        "color: {} ({})",
        conf.style.color,
        if color_on { "on" } else { "off" }
    );
    if conf.style.prefer_eyecandy {
        println!("eyecandy: yes (Nerd Font glyphs; needs a Nerd Font terminal)");
    } else {
        println!("eyecandy: no (TTY-safe hash/ascii glyphs)");
    }
    let d = &conf.download;
    println!("download:");
    println!("  connections = {}", d.connections);
    println!(
        "  chunk_size = {} ({:.1} MiB)",
        d.chunk_size,
        d.chunk_size as f64 / 1_048_576.0
    );
    println!("  max_attempts = {}", d.max_attempts);
    println!("  retry_base_ms = {}", d.retry_base_ms);
    println!("  retry_max_ms = {}", d.retry_max_ms);
    println!("  checkpoint_ms = {}", d.checkpoint_ms);
    println!("  resume = {}", d.resume);
    println!("use `shard config set <key> <value>` to change one setting");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{config, hash_file_hex, non_empty, resolve_auth, verify_payload};
    use shard_core::engine::manifest::{ChunkEntry, ManifestTemplate, RemoteSnapshot};

    #[test]
    fn resolve_auth_returns_flag_value() {
        let conf = config::Config::default();
        let auth = resolve_auth(Some("alice:hunter2"), &conf).expect("flag provided");
        assert_eq!(auth.username, "alice");
        assert_eq!(auth.password, "hunter2");
    }

    #[test]
    fn resolve_auth_falls_back_to_config() {
        let mut conf = config::Config::default();
        conf.download.auth_user = "bob".into();
        conf.download.auth_password = "pass123".into();
        let auth = resolve_auth(None, &conf).expect("config user set");
        assert_eq!(auth.username, "bob");
        assert_eq!(auth.password, "pass123");
    }

    #[test]
    fn resolve_auth_returns_none_when_empty() {
        let conf = config::Config::default();
        assert!(resolve_auth(None, &conf).is_none());
    }

    #[test]
    fn non_empty_normalizes_whitespace() {
        assert_eq!(non_empty("  hello  "), Some("hello".into()));
        assert_eq!(non_empty(""), None);
        assert_eq!(non_empty("   "), None);
    }

    fn write_manifest(path: &std::path::Path, sha: String) {
        let template = ManifestTemplate {
            url: "https://example.com/v.bin".into(),
            final_url: "https://example.com/v.bin".into(),
            filename: "v.bin".into(),
            remote: RemoteSnapshot {
                size: 11,
                etag: None,
                last_modified: None,
            },
            chunk_size: 11,
        };
        let chunks = vec![ChunkEntry {
            start: 0,
            end: 10,
            downloaded: 11,
        }];
        template
            .into_manifest(chunks, Some(sha))
            .save_atomic(path)
            .unwrap();
    }

    fn scratch(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn verify_passes_when_the_file_matches_the_manifest() {
        let dir = scratch("shard-verify-ok");
        let file = dir.join("v.bin");
        std::fs::write(&file, b"hello world").unwrap();
        let sha = hash_file_hex(&file).unwrap();
        write_manifest(&file, sha.clone());
        verify_payload(&file).expect("matching hash verifies");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn verify_fails_on_a_tampered_file() {
        let dir = scratch("shard-verify-bad");
        let file = dir.join("v.bin");
        std::fs::write(&file, b"hello world").unwrap();
        let sha = hash_file_hex(&file).unwrap();
        write_manifest(&file, sha.clone());
        std::fs::write(&file, b"hello world!").unwrap();
        assert!(verify_payload(&file).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn verify_reports_a_missing_manifest() {
        let dir = scratch("shard-verify-nomanifest");
        let file = dir.join("v.bin");
        std::fs::write(&file, b"hello world").unwrap();
        assert!(verify_payload(&file).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
