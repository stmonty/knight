use knight::sandbox::{http, runtime::Runtimes, service, store::Store};
use std::{
    fs::OpenOptions,
    net::Ipv4Addr,
    sync::{Arc, Mutex},
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    const USAGE: &str = "Usage: knight serve [database=knight.sqlite] [port=7448] [config.json]\nStarts the Linux rollout sandbox on 127.0.0.1. KNIGHT_CAPACITY sets the number of live attempts (default 8).";
    if args.len() == 1 {
        match args[0].as_str() {
            "-h" | "--help" => {
                println!("{USAGE}");
                return Ok(());
            }
            "-V" | "--version" => {
                println!("knight {}", env!("CARGO_PKG_VERSION"));
                return Ok(());
            }
            _ => {}
        }
    }
    if args.first().map(String::as_str) != Some("serve") || args.len() > 4 {
        return Err(USAGE.into());
    }
    let path = args.get(1).map(String::as_str).unwrap_or("knight.sqlite");
    if path.is_empty() || path == ":memory:" || path.starts_with("file:") {
        return Err("use a local database file".into());
    }
    let port = args
        .get(2)
        .map(String::as_str)
        .unwrap_or("7448")
        .parse::<u16>()?;
    let capacity: usize = std::env::var("KNIGHT_CAPACITY")
        .unwrap_or_else(|_| "8".into())
        .parse()?;
    if !(1..=256).contains(&capacity) {
        return Err("KNIGHT_CAPACITY must be 1..256".into());
    }
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    lock.try_lock()
        .map_err(|e| format!("database already owned: {e}"))?;
    let runtimes = Arc::new(Runtimes::open(args.get(3).map(String::as_str))?);
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    let mut db = Store::open(path, capacity)?;
    db.recover()?;
    let store = Arc::new(Mutex::new(db));
    let (stop, rx) = tokio::sync::watch::channel(false);
    let mut worker = tokio::spawn(service::serve(
        store.clone(),
        runtimes.clone(),
        capacity,
        rx,
    ));
    eprintln!("Knight listening on http://{}", listener.local_addr()?);
    let app = http::router(store, runtimes, capacity);
    let http = async {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let mut term =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                        .expect("SIGTERM handler");
                tokio::select! {_=tokio::signal::ctrl_c()=>(),_=term.recv()=>()}
            })
            .await
    };
    tokio::select! {
        res=&mut worker=>{res??;return Err("sandbox scheduler stopped".into());},
        res=http=>{res?;}
    }
    let _ = stop.send(true);
    worker.await??;
    Ok(())
}
