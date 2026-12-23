//! The client on the wire, against servers that answer with prepared bytes.

use byok_device::http::{Ask, Client, HttpError, Request};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::Command;
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;

const REMOTE: &str = "HTTP_REMOTE";
const LOCAL: &str = "HTTP_LOCAL";
const LONG: Duration = Duration::from_secs(60);

fn request(deadline: Duration) -> Request<'static> {
    Request {
        path: "/path",
        token: None,
        ask: Ask::Get,
        deadline,
        idempotency_key: None,
        max_answer_bytes: 100,
    }
}

/// Gives its first connection to `serve`, whose result comes back.
fn server<T: Send + 'static>(
    serve: impl FnOnce(TcpStream) -> T + Send + 'static,
) -> (String, Receiver<T>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (sender, result) = channel();
    std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let _ = sender.send(serve(stream));
    });
    (address, result)
}

/// Answers `text`, and returns when the client has ended the connection.
fn answer(text: String) -> impl FnOnce(TcpStream) {
    move |mut stream| {
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut line = String::new();
        while line != "\r\n" {
            line.clear();
            reader.read_line(&mut line).unwrap();
        }
        stream.write_all(text.as_bytes()).unwrap();
        // An end or an error, but no more bytes.
        assert_eq!(reader.read(&mut [0]).unwrap_or(0), 0);
    }
}

#[tokio::test]
async fn the_limits_of_a_request_cover_the_body() {
    // Neither answer ever ends.
    let long = format!("HTTP/1.1 200 X\r\n\r\n{}", "x".repeat(101));
    let (address, ended) = server(answer(long));
    let client = Client::new(&format!("http://{address}")).unwrap();
    let error = client.send(&request(LONG)).await.unwrap_err();
    assert!(matches!(error, HttpError::Answer(_)), "{error}");
    wait(&ended).await;

    let stuck = "HTTP/1.1 200 X\r\ncontent-length: 9\r\n\r\nx".to_owned();
    let (address, ended) = server(answer(stuck));
    let client = Client::new(&format!("http://{address}")).unwrap();
    let error = client.send(&request(Duration::from_millis(300))).await;
    assert!(matches!(error, Err(HttpError::Network(_))));
    wait(&ended).await;
}

#[tokio::test]
async fn a_dropped_poll_ends_its_connection() {
    let (address, ended) = server(answer(String::new()));
    let client = Client::new(&format!("http://{address}")).unwrap();
    let request = request(LONG);
    let poll = client.send(&request);
    let dropped = tokio::time::timeout(Duration::from_millis(300), poll).await;
    assert!(dropped.is_err());
    wait(&ended).await;
}

/// The client ends a connection in the background, which needs this thread.
async fn wait<T>(result: &Receiver<T>) -> T {
    for _ in 0..1000 {
        if let Ok(result) = result.try_recv() {
            return result;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the connection is still open");
}

/// Not a test. This is where a started process enters the executable, with a proxy in its
/// environment.
#[tokio::test]
async fn actor() {
    let Ok(remote) = std::env::var(REMOTE) else {
        return;
    };
    for url in [remote, std::env::var(LOCAL).unwrap()] {
        let client = Client::new(&url).unwrap();
        client.send(&request(LONG)).await.unwrap_err();
    }
    std::process::exit(0);
}

#[tokio::test]
async fn only_a_remote_host_is_reached_through_the_proxy_of_the_environment() {
    let first_line = |stream| {
        let mut line = Vec::new();
        BufReader::new(stream).read_until(b'\n', &mut line).unwrap();
        String::from_utf8_lossy(&line).into_owned()
    };
    let (proxy, asked) = server(first_line);
    let (local, greeted) = server(|mut stream: TcpStream| {
        let mut first = [0];
        stream.read_exact(&mut first).unwrap();
        first[0]
    });
    let mut command = Command::new(std::env::current_exe().unwrap());
    for name in [
        "NO_PROXY",
        "no_proxy",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
    ] {
        command.env_remove(name);
    }
    let status = command
        .args(["http::actor", "--exact"])
        .env("HTTPS_PROXY", format!("http://{proxy}"))
        .env(REMOTE, "https://host.example")
        .env(LOCAL, format!("https://{local}"))
        .status()
        .unwrap();
    assert!(status.success());
    let asked = asked.recv_timeout(LONG).unwrap();
    assert_eq!(asked.trim(), "CONNECT host.example:443 HTTP/1.1");
    // The first byte of a TLS handshake.
    assert_eq!(greeted.recv_timeout(LONG).unwrap(), 0x16);
}
