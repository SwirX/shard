use clap::{Parser, Subcommand};
use shard_client::Client;
use shard_native_host::{Browser, read_frame, write_frame};
use shard_rpc::{Request, ServerEvent};
use std::io;
use std::sync::mpsc;

#[derive(Parser)]
#[command(
    name = "shard-native-host",
    version,
    about = "Script shard's native-messaging bridge or run it"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Write browser native-messaging manifests pointing at this binary.
    Install {
        #[arg(
            long,
            help = "extension id to allow (repeatable; default one placeholder)"
        )]
        extension: Vec<String>,
        #[arg(long, value_enum, help = "only write the manifest for this browser")]
        browser: Option<Browser>,
    },
    /// Remove the native-messaging manifests registered for this host.
    Uninstall {
        #[arg(long, value_enum, help = "only remove the manifest for this browser")]
        browser: Option<Browser>,
    },
    /// Show where the host is registered and whether it still resolves.
    Status,
}

/// Relay requests between the browser's native-messaging pipe and the daemon,
/// or act on one of the manifest subcommands when given.
fn main() -> io::Result<()> {
    let cli = Cli::parse_from(strip_caller_origin(std::env::args_os().collect()));
    match cli.command {
        Some(Command::Install { extension, browser }) => install(&extension, browser),
        Some(Command::Uninstall { browser }) => uninstall(browser),
        Some(Command::Status) => status(),
        None => run_bridge(),
    }
}

/// Chromium launches a native-messaging host with the caller origin as its
/// first argument (`chrome-extension://<id>/`); Firefox passes other things.
/// Drop a URL-shaped first argument so clap only sees our own flags.
fn strip_caller_origin(mut args: Vec<std::ffi::OsString>) -> Vec<std::ffi::OsString> {
    if let Some(first) = args.get(1)
        && first.to_string_lossy().contains("://")
    {
        args.remove(1);
    }
    args
}

fn install(extensions: &[String], browser: Option<Browser>) -> io::Result<()> {
    let host_path = std::env::current_exe()?;
    let browsers = match browser {
        Some(browser) => vec![browser],
        None => vec![Browser::Firefox, Browser::Chrome, Browser::Chromium],
    };
    for browser in browsers {
        let file = shard_native_host::install(browser, &host_path, extensions)?;
        println!("{} -> {}", browser_short(browser), file.display());
    }
    Ok(())
}

fn uninstall(browser: Option<Browser>) -> io::Result<()> {
    let browsers = match browser {
        Some(browser) => vec![browser],
        None => vec![Browser::Firefox, Browser::Chrome, Browser::Chromium],
    };
    for browser in browsers {
        match shard_native_host::uninstall(browser)? {
            Some(path) => println!("{}: removed {}", browser_short(browser), path.display()),
            None => println!("{}: nothing registered", browser_short(browser)),
        }
    }
    Ok(())
}

fn status() -> io::Result<()> {
    let installed = shard_native_host::installed();
    if installed.is_empty() {
        println!("no native-messaging manifests registered");
        return Ok(());
    }
    for host in installed {
        println!(
            "{}: {}",
            browser_short(host.browser),
            host.manifest_path.display()
        );
        match host.host_path {
            Some(path) => println!(
                "  host: {} ({})",
                path.display(),
                if host.host_exists {
                    "present"
                } else {
                    "MISSING"
                }
            ),
            None => println!("  host: <not set>"),
        }
        println!("  allowed: {}", host.allowed.join(", "));
    }
    Ok(())
}

fn browser_short(browser: Browser) -> &'static str {
    match browser {
        Browser::Firefox => "firefox",
        Browser::Chrome => "google-chrome",
        Browser::Chromium => "chromium",
    }
}

/// The streaming bridge itself. Standard input is read on the main thread;
/// replies and watch snapshots go to a dedicated stdout thread via a channel
/// so the async runtime never borrows the (non-Send) terminal streams.
fn run_bridge() -> io::Result<()> {
    let mut stdin = io::stdin().lock();

    let (frames_tx, frames_rx) = mpsc::channel::<Vec<u8>>();
    let stdin_closed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer_stdin_closed = stdin_closed.clone();
    let writer = std::thread::spawn(move || -> io::Result<()> {
        use std::sync::atomic::Ordering;
        use std::sync::mpsc::RecvTimeoutError;
        use std::time::Duration;

        let stdout = io::stdout();
        let mut out = stdout.lock();
        loop {
            match frames_rx.recv_timeout(Duration::from_millis(100)) {
                Ok(frame) => write_frame(&mut out, &frame)?,
                Err(RecvTimeoutError::Timeout) => {
                    if writer_stdin_closed.load(Ordering::Relaxed) {
                        break;
                    }
                }
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
        Ok(())
    });

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;

    while let Some(frame) = read_frame(&mut stdin)? {
        let request: Option<Request> = serde_json::from_slice(&frame).ok();
        let Some(request) = request else {
            continue;
        };
        if request == Request::Watch {
            // The watch stream runs until the daemon closes the socket, so it
            // must not block the stdin loop: requests sent after `watch`
            // (start, pause, cancel, ...) still need to be relayed.
            let frames_tx = frames_tx.clone();
            std::thread::spawn(move || {
                let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                else {
                    return;
                };
                let _ = relay_watch(&runtime, &frames_tx);
                // The watch stream is the frontend's lifeline: once the daemon
                // closes it, leaving the port open would make the browser look
                // connected to a dead bridge. Give the writer a moment to flush
                // the last frame, then close the port by exiting.
                std::thread::sleep(std::time::Duration::from_millis(150));
                std::process::exit(0);
            });
        } else {
            relay_request(&runtime, &request, &frames_tx)?;
        }
    }
    stdin_closed.store(true, std::sync::atomic::Ordering::Relaxed);
    drop(frames_tx);
    match writer.join() {
        Ok(result) => result?,
        Err(panic) => {
            return Err(io::Error::other(format!(
                "writer thread crashed: {panic:?}"
            )));
        }
    }
    Ok(())
}

/// One request/response hop. An unreachable daemon becomes a structured
/// error so the extension can surface it.
fn relay_request(
    runtime: &tokio::runtime::Runtime,
    request: &Request,
    frames_tx: &mpsc::Sender<Vec<u8>>,
) -> io::Result<()> {
    let response = runtime.block_on(async {
        let mut client = match Client::connect_auto().await {
            Ok(client) => client,
            Err(err) => {
                return shard_rpc::Response::Error {
                    code: "daemon_unreachable".into(),
                    message: err.to_string(),
                };
            }
        };
        match client.request(request).await {
            Ok(response) => response,
            Err(err) => shard_rpc::Response::Error {
                code: "daemon_error".into(),
                message: err.to_string(),
            },
        }
    });
    let frame = serde_json::to_vec(&response).expect("protocol responses serialize");
    frames_tx.send(frame).map_err(io::Error::other)
}

/// Streaming watch: write snapshots until the daemon closes the socket.
/// An empty snapshot tells the extension the daemon is not answering.
fn relay_watch(
    runtime: &tokio::runtime::Runtime,
    frames_tx: &mpsc::Sender<Vec<u8>>,
) -> io::Result<()> {
    runtime.block_on(async {
        let mut client = match Client::connect_auto().await {
            Ok(client) => client,
            Err(_) => {
                let event = ServerEvent::Snapshot {
                    downloads: Vec::new(),
                };
                let frame = serde_json::to_vec(&event).expect("events serialize");
                frames_tx.send(frame).map_err(io::Error::other)?;
                return Ok(());
            }
        };
        if client.watch().await.is_err() {
            return Ok(());
        }
        while let Ok(event) = client.next_event().await {
            let frame = serde_json::to_vec(&event).expect("events serialize");
            frames_tx.send(frame).map_err(io::Error::other)?;
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;

    fn args(items: &[&str]) -> Vec<OsString> {
        items.iter().map(OsString::from).collect()
    }

    #[test]
    fn drops_the_chromium_caller_origin() {
        assert_eq!(
            strip_caller_origin(args(&["shard-native-host", "chrome-extension://abc/"])),
            args(&["shard-native-host"])
        );
    }

    #[test]
    fn keeps_the_install_subcommand() {
        assert_eq!(
            strip_caller_origin(args(&[
                "shard-native-host",
                "install",
                "--browser",
                "chromium"
            ])),
            args(&["shard-native-host", "install", "--browser", "chromium"])
        );
    }

    #[test]
    fn keeps_flags_in_first_position() {
        assert_eq!(
            strip_caller_origin(args(&["shard-native-host", "--version"])),
            args(&["shard-native-host", "--version"])
        );
    }
}
