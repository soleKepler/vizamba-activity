use activity_core::SessionKey;
use activity_server::{config::Config, db, router, AppState};
use std::{future::IntoFuture, net::SocketAddr, os::unix::fs::PermissionsExt};

/// How long open requests get to finish when the service is asked to stop (`docker stop` kills after 10 s).
const SHUTDOWN_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

fn load_or_create_key(dir: &std::path::Path) -> std::io::Result<SessionKey> {
    let path = dir.join("session.key");
    if let Ok(bytes) = std::fs::read(&path) {
        if let Some(key) = SessionKey::from_bytes(bytes) {
            return Ok(key);
        }
    }
    let key = SessionKey::generate();
    std::fs::write(&path, key.as_bytes())?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
    Ok(key)
}

/// `soundera-activity --health`: ask the running service on `BIND` whether it is well (exit 0) or not (exit 1). Used by
/// the Docker health check, so the image needs no curl.
fn health_check() -> bool {
    use std::io::{Read, Write};
    let bind = std::env::var("BIND").unwrap_or_else(|_| "127.0.0.1:4540".into());
    // A service bound to all addresses is reached through the local one.
    let address = bind.replace("0.0.0.0", "127.0.0.1").replace("[::]", "[::1]");
    let Ok(mut stream) = std::net::TcpStream::connect_timeout(&match address.parse() { Ok(a) => a, Err(_) => return false }, std::time::Duration::from_secs(3)) else { return false };
    let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(3)));
    if stream.write_all(b"GET /activity/v1/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").is_err() {
        return false;
    }
    let mut answer = String::new();
    let _ = stream.read_to_string(&mut answer);
    answer.starts_with("HTTP/1.1 200")
}

/// `--remove-user NAME` and `--rename-user OLD NEW`, for when an account is deleted or renamed on the music server. Works
/// on the database in `DATA_DIR`, needs nothing else, and makes nothing that is not there. Gives the exit code.
fn manage_users(args: &[String]) -> i32 {
    let path = std::path::PathBuf::from(std::env::var("DATA_DIR").unwrap_or_else(|_| "data".into())).join("activity.db");
    if !path.is_file() {
        eprintln!("soundera-activity: there is no database at {} (set DATA_DIR to the service's data folder)", path.display());
        return 1;
    }
    let done = db::open(&path).map_err(|e| format!("the database: {e}")).and_then(|conn| match args {
        [command, name] if command == "--remove-user" => match db::remove_user(&conn, name).map_err(|e| format!("the database: {e}"))? {
            Some(others) if others.is_empty() => Ok(format!("removed {name}")),
            Some(others) => Ok(format!("removed {name}; other spellings are still there: {}", others.join(", "))),
            None => Err(format!("there is no user {name} (names are exact here)")),
        },
        [command, old, new] if command == "--rename-user" => db::rename_user(&conn, old, new).map(|()| format!("renamed {old} to {new}")),
        _ => Err("usage: --remove-user NAME, or --rename-user OLD NEW".to_string()),
    });
    match done {
        Ok(words) => {
            println!("{words}. Restart the service so that it forgets what it holds in memory.");
            0
        }
        Err(words) => {
            eprintln!("soundera-activity: {words}");
            1
        }
    }
}

#[tokio::main]
async fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("--version") | Some("-V") => {
            println!("soundera-activity {}", env!("CARGO_PKG_VERSION"));
            return;
        }
        Some("--remove-user") | Some("--rename-user") => std::process::exit(manage_users(&std::env::args().skip(1).collect::<Vec<_>>())),
        Some("--health") => std::process::exit(if health_check() { 0 } else { 1 }),
        Some("--verify") => {
            // soundera-activity --verify FILE SIGNATURE_FILE: prints the signed comment and exits 0 when the file is
            // genuine (signed with the release key); used by deploy/update.sh.
            let (Some(file), Some(sig)) = (std::env::args().nth(2), std::env::args().nth(3)) else {
                eprintln!("usage: soundera-activity --verify FILE SIGNATURE_FILE");
                std::process::exit(2);
            };
            let (Ok(data), Ok(sig)) = (std::fs::read(&file), std::fs::read_to_string(&sig)) else {
                eprintln!("could not read the files");
                std::process::exit(1);
            };
            match activity_server::update::verify(activity_server::update::PUBLIC_KEY, &data, &sig) {
                Some(comment) => {
                    println!("{comment}");
                    return;
                }
                None => {
                    eprintln!("the signature does not match this file");
                    std::process::exit(1);
                }
            }
        }
        Some("--check-update") => {
            let http = reqwest::Client::builder().timeout(std::time::Duration::from_secs(15)).redirect(reqwest::redirect::Policy::none()).build().expect("http client");
            match activity_server::update::latest_version(&http).await {
                Ok(latest) => match activity_server::update::notice(env!("CARGO_PKG_VERSION"), &latest) {
                    Some(words) => println!("{words}"),
                    None => println!("soundera-activity {} is the newest version", env!("CARGO_PKG_VERSION")),
                },
                Err(e) => {
                    eprintln!("could not check: {e}");
                    std::process::exit(1);
                }
            }
            return;
        }
        Some("--help") | Some("-h") => {
            println!("soundera-activity {}\n\nA companion service for SoundEra: live presence, follows, reactions, chat.\nConfigured with environment variables: NAVIDROME_URL (required), BIND, DATA_DIR, CLIENT_IP_HEADER (the header a reverse proxy puts each client address in), RUST_LOG, UPDATE_CHECK (off to stop the daily look for a newer version).\n\n  --health   ask the running service whether it is well (exit code 0 or 1)\n  --version  print the version\n  --check-update  say whether a newer version exists\n  --verify FILE SIG  check a downloaded release file against its signature\n  --remove-user NAME  delete everything kept about a person (uses DATA_DIR)\n  --rename-user OLD NEW  move a person's data to a new name (uses DATA_DIR)\n\nSee https://github.com/ennuiLife/SoundEra-Activity", env!("CARGO_PKG_VERSION"));
            return;
        }
        Some(other) => {
            eprintln!("soundera-activity: unknown option {other} (try --help)");
            std::process::exit(2);
        }
        None => {}
    }
    tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into())).init();
    tracing::info!("SoundEra Activity {} ({} {}) starting", env!("CARGO_PKG_VERSION"), std::env::consts::OS, std::env::consts::ARCH);
    let config = match Config::from_env() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("soundera-activity: {e}");
            std::process::exit(2);
        }
    };
    if config.navidrome_is_unprotected() {
        tracing::warn!("NAVIDROME_URL is plain http to another machine: logins travel unprotected. Use https.");
    }
    std::fs::create_dir_all(&config.data_dir).expect("data folder");
    let _ = std::fs::set_permissions(&config.data_dir, std::fs::Permissions::from_mode(0o700));
    let key = load_or_create_key(&config.data_dir).expect("session key");
    let conn = db::open(&config.data_dir.join("activity.db")).expect("database");
    let _ = std::fs::set_permissions(config.data_dir.join("activity.db"), std::fs::Permissions::from_mode(0o600));
    let bind = config.bind.clone();
    let config_dir = config.data_dir.clone();
    let app = router(AppState::new(config, key, conn));
    let listener = tokio::net::TcpListener::bind(&bind).await.expect("bind");
    if std::env::var("UPDATE_CHECK").map(|v| v.eq_ignore_ascii_case("off")).unwrap_or(false) {
        tracing::info!("looking for newer versions is switched off (UPDATE_CHECK=off)");
    } else {
        // Once a day: one request to GitHub, and one log line when there is something newer. Nothing is downloaded.
        tokio::spawn(async {
            let http = reqwest::Client::builder().timeout(std::time::Duration::from_secs(15)).redirect(reqwest::redirect::Policy::none()).build().expect("http client");
            loop {
                match activity_server::update::latest_version(&http).await {
                    Ok(latest) => {
                        if let Some(words) = activity_server::update::notice(env!("CARGO_PKG_VERSION"), &latest) {
                            tracing::warn!("{words}");
                        }
                    }
                    Err(e) => tracing::debug!("could not look for a newer version: {e}"),
                }
                tokio::time::sleep(std::time::Duration::from_secs(24 * 3600)).await;
            }
        });
    }
    tracing::info!("SoundEra Activity {} is listening on {bind}, data in {}", env!("CARGO_PKG_VERSION"), config_dir.display());
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let asked = shutdown_asked();
    tokio::spawn(async move {
        asked.await;
        let _ = stop.send(true);
    });
    let mut serving = stopped.clone();
    let mut waiting = stopped;
    let serve = axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>()).with_graceful_shutdown(async move { let _ = serving.wait_for(|s| *s).await; });
    tokio::select! {
        r = serve.into_future() => r.expect("serve"),
        // Requests that wait for something (and WebSockets) would hold the process for much longer than it has.
        _ = async move { let _ = waiting.wait_for(|s| *s).await; tokio::time::sleep(SHUTDOWN_GRACE).await } => tracing::info!("stopping; requests still waiting were cut off"),
    }
}

/// Ends when the service is asked to stop: Ctrl+C, or the SIGTERM that `docker stop` and systemd send. As process 1 in
/// a container, a signal nobody listens for is ignored. The listening starts at once, not when it is first waited for.
fn shutdown_asked() -> impl std::future::Future<Output = ()> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut term = signal(SignalKind::terminate()).expect("signal handler");
    let mut int = signal(SignalKind::interrupt()).expect("signal handler");
    async move {
        tokio::select! {
            _ = term.recv() => {}
            _ = int.recv() => {}
        }
    }
}
