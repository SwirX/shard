//! Minimal in-process HTTP serving of fixture routes for HLS tests.

use std::collections::HashMap;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

pub struct HlsTestServer {
    pub addr: std::net::SocketAddr,
}

pub async fn spawn(routes: Vec<(String, Vec<u8>)>) -> HlsTestServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let routes = Arc::new(routes.into_iter().collect::<HashMap<_, _>>());
    tokio::spawn(serve(listener, Arc::clone(&routes)));
    HlsTestServer { addr }
}

async fn serve(listener: TcpListener, routes: Arc<HashMap<String, Vec<u8>>>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            break;
        };
        let routes = Arc::clone(&routes);
        tokio::spawn(handle(stream, routes));
    }
}

async fn handle(stream: TcpStream, routes: Arc<HashMap<String, Vec<u8>>>) {
    let mut reader = BufReader::new(stream);
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).await.is_err() {
        return;
    }
    let mut line = String::new();
    loop {
        if reader.read_line(&mut line).await.is_err() {
            return;
        }
        if line == "\r\n" {
            break;
        }
        line.clear();
    }
    let path = request_line
        .split_whitespace()
        .nth(1)
        .map(|value| value.to_string())
        .unwrap_or_else(|| "/".to_string());
    if let Some(body) = routes.get(&path) {
        write_response(reader.into_inner(), "200 OK", body).await;
    } else {
        write_response(reader.into_inner(), "404 Not Found", b"not found").await;
    }
}

async fn write_response(mut stream: TcpStream, status: &str, body: &[u8]) {
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(header.as_bytes()).await;
    let _ = stream.write_all(body).await;
}
