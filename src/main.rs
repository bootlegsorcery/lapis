use anyhow::Result;
use clap::Parser;
use futures::{StreamExt, SinkExt};
use notify::{Config, RecommendedWatcher, RecursiveMode, Watcher, EventKind};
use std::path::{Path, PathBuf};
use tokio::process::Command;
use tokio::sync::broadcast;
use tokio::sync::broadcast::Sender;
use warp::http::Response;
use warp::hyper::Body;
use warp::Filter;
use mime_guess::mime;

#[derive(Parser, Debug)]
#[command(name = "lapis", about = "A simple live reload server")]
struct Opt {
    /// The build command to run when files change
    #[arg(short = 'c', long)]
    build_cmd: String,

    /// Port to serve on
    #[arg(short = 'p', long, default_value_t = 3000)]
    port: u16,

    /// Directory to watch for changes
    #[arg(short = 'w', long)]
    watch_dir: PathBuf,

    /// Directory to serve files from
    #[arg(short = 's', long)]
    serve_dir: PathBuf,

    /// Directory to run the build command in (default: current directory)
    #[arg(short = 'b', long)]
    build_dir: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let opt = Opt::parse();

    let build_dir = opt
        .build_dir
        .clone()
        .unwrap_or_else(|| std::env::current_dir().expect("Could not get current directory"));

    println!("Live reload server");
    println!("  build command: {}", opt.build_cmd);
    println!("  watch dir    : {}", opt.watch_dir.display());
    println!("  serve dir    : {}", opt.serve_dir.display());
    println!("  build dir    : {}", build_dir.display());
    println!("  port         : {}", opt.port);

    let (tx, _rx) = broadcast::channel::<()>(16);

    let watch_dir = opt.watch_dir.clone();
    let build_command = opt.build_cmd.clone();
    let build_dir_clone = build_dir.clone();

    let watch_dir_for_watcher = watch_dir.clone();
    let build_command_for_watcher = build_command.clone();
    let tx_clone = tx.clone();

    tokio::spawn(async move {
        if let Err(e) =
            watch_loop(&watch_dir_for_watcher, &build_command_for_watcher, tx_clone, &build_dir_clone).await
        {
            eprintln!("Watcher error: {:?}", e);
        }
    });

    if let Err(e) = run_build_command(&build_command, &build_dir, &watch_dir).await {
        eprintln!("Initial build failed: {:?}", e);
    }

    let serve_root = opt.serve_dir.clone();
    let ws_route = warp::path("livereload")
        .and(warp::ws())
        .and(with_broadcast(tx.clone()))
        .map(|ws: warp::ws::Ws, tx: Sender<()>| {
            ws.on_upgrade(move |socket| client_connection(socket, tx))
        });

    let files = warp::get()
        .and(warp::path::full())
        .and(with_serve_root(serve_root.clone()))
        .and_then(handle_file_request);

    let routes = ws_route.or(files).with(warp::log("live-reload"));

    println!("Serving on http://0.0.0.0:{}", opt.port);
    warp::serve(routes).run(([0, 0, 0, 0], opt.port)).await;

    Ok(())
}

fn with_broadcast(
    tx: Sender<()>,
) -> impl Filter<Extract = (Sender<()>,), Error = std::convert::Infallible> + Clone {
    warp::any().map(move || tx.clone())
}

fn with_serve_root(
    root: PathBuf,
) -> impl Filter<Extract = (PathBuf,), Error = std::convert::Infallible> + Clone {
    warp::any().map(move || root.clone())
}

async fn client_connection(ws: warp::ws::WebSocket, tx: Sender<()>) {
    let (mut ws_tx, mut ws_rx) = ws.split();
    let mut rx = tx.subscribe();

    let forward = async move {
        loop {
            match rx.recv().await {
                Ok(_) => {
                    let msg = warp::ws::Message::text("reload");
                    if let Err(e) = ws_tx.send(msg).await {
                        eprintln!("ws send err: {:?}", e);
                        break;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    };

    let receive = async move {
        while let Some(Ok(_)) = ws_rx.next().await {}
    };

    tokio::select! {
        _ = forward => {},
        _ = receive => {},
    }
}

async fn handle_file_request(full: warp::path::FullPath, serve_root: PathBuf) -> Result<impl warp::Reply, warp::Rejection> {
    let req_path = full.as_str();
    let rel = req_path.strip_prefix('/').unwrap_or(req_path);
    let mut fs_path = serve_root.join(rel);

    if fs_path.is_dir() {
        fs_path = fs_path.join("index.html");
    }

    if !fs_path.exists() {
        let fallback = serve_root.join("index.html");
        if fallback.exists() {
            fs_path = fallback;
        } else {
            return Ok(Response::builder()
                .status(404)
                .body(Body::from("404 Not Found")));
        }
    }

    let mime = mime_guess::from_path(&fs_path).first_or_octet_stream();
    let is_html = mime.type_() == mime::TEXT && mime.subtype() == mime::HTML;

    match tokio::fs::read(&fs_path).await {
        Ok(body) => {
            if is_html {
                let snippet = live_reload_snippet();
                if let Ok(mut s) = String::from_utf8(body) {
                    if let Some(pos) = s.to_lowercase().rfind("</body>") {
                        s.insert_str(pos, &snippet);
                    } else {
                        s.push_str(&snippet);
                    }
                    Ok(Response::builder()
                        .header("content-type", "text/html; charset=utf-8")
                        .body(Body::from(s)))
                } else {
                    Ok(Response::builder()
                        .header("content-type", mime.to_string())
                        .body(Body::from("Invalid UTF-8 in HTML")))
                }
            } else {
                Ok(Response::builder()
                    .header("content-type", mime.to_string())
                    .body(Body::from(body)))
            }
        }
        Err(_) => Ok(Response::builder()
            .status(500)
            .body(Body::from("500 Internal Server Error"))),
    }
}

fn live_reload_snippet() -> String {
    r#"
<script>
(function(){
  function connect(){
    var proto = (location.protocol === 'https:') ? 'wss://' : 'ws://';
    var host = location.host;
    var ws = new WebSocket(proto + host + '/livereload');
    ws.onmessage = function(evt){
      if(evt.data === 'reload'){
        console.log('[livereload] reload requested');
        location.reload();
      }
    };
    ws.onclose = function(){ setTimeout(connect, 1000); };
    ws.onerror = function(){ ws.close(); };
  }
  connect();
})();
</script>
"#.to_string()
}

async fn watch_loop(
    watch_dir: &Path,
    build_command: &str,
    tx: Sender<()>,
    build_dir: &Path,
) -> Result<()> {
    let (event_tx, mut event_rx) = tokio::sync::mpsc::channel::<notify::Result<notify::Event>>(64);

    let mut watcher = RecommendedWatcher::new(
        move |res| {
            let _ = event_tx.blocking_send(res);
        },
        Config::default().with_poll_interval(std::time::Duration::from_millis(200)),
    )?;

    watcher.watch(watch_dir, RecursiveMode::Recursive)?;

    loop {
        let mut changed = false;
        if let Some(res) = event_rx.recv().await {
            if let Ok(ev) = res {
            	// eprintln!("{:?}", ev);
                match ev.kind {
                    EventKind::Modify(_) | EventKind::Create(_) | EventKind::Remove(_) | EventKind::Any => {
                        changed = true;
                    }
                    _ => {}
                }
            }
        }
        if changed {
            if let Err(e) = run_build_command(build_command, build_dir, watch_dir).await {
                eprintln!("Build failed: {:?}", e);
            } else {
                let _ = tx.send(());
            }
        }
    }
}

async fn run_build_command(command: &str, build_dir: &Path, _watch_dir: &Path) -> Result<()> {
    // println!("Running build: {}", command);
    let mut parts = command.split_whitespace();
    let program = parts.next().unwrap();
    let args: Vec<&str> = parts.collect();

    let status = Command::new(program)
        .args(&args)
        .current_dir(build_dir)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .await?;

    if !status.success() {
        eprintln!("Build command failed");
    }
    Ok(())
}
