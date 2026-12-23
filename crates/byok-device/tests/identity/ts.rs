//! The published TypeScript server. `tests/ts/run.sh` installs it and starts this test.

use crate::connection::transport;
use crate::device::{Device, until_stopped};
use byok_device::http::{Client, Request};
use byok_device::identity::{Identity, IdentityError};
use byok_device::mailbox::Transport as _;
use byok_wire::v9::Count;
use serde_json::Value;
use std::io::{BufRead, BufReader, Lines, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

/// `server.mjs` answers each line with one line of JSON.
struct Server {
    process: Child,
    input: ChildStdin,
    output: Lines<BufReader<ChildStdout>>,
}

impl Server {
    fn start() -> Self {
        let script = std::env::var_os("BYOK_TS_SERVER").expect("run tests/ts/run.sh");
        let mut process = Command::new("node")
            .arg(script)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let input = process.stdin.take().unwrap();
        let output = BufReader::new(process.stdout.take().unwrap()).lines();
        Self {
            process,
            input,
            output,
        }
    }

    fn ask(&mut self, line: &str) -> Value {
        writeln!(self.input, "{line}").unwrap();
        serde_json::from_str(&self.output.next().unwrap().unwrap()).unwrap()
    }

    fn text(&mut self, line: &str) -> String {
        self.ask(line).as_str().unwrap().to_owned()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

#[tokio::test]
#[ignore = "needs Node: run tests/ts/run.sh"]
async fn the_typescript_server_agrees() {
    let mut server = Server::start();
    let url = server.text("url");
    let device = Device::new();
    let identity = device.open(&url);
    let id = |identity: &Identity| {
        let installation = identity.installation().unwrap();
        serde_json::json!([installation.device_id.as_str()])
    };

    identity.pair(&server.text("code")).await.unwrap();
    assert_accepted(&url, &identity).await;
    assert_eq!(server.ask("devices"), id(&identity));
    let rejected = identity.pair("unknown").await;
    assert!(matches!(rejected, Err(IdentityError::CodeRejected)));

    identity.reject_token(&identity.access_token().await.unwrap());
    assert_accepted(&url, &identity).await;
    drop(identity);

    // The process dies between the registration and the write of the answer.
    let mut process = device.pair_elsewhere(&url, &server.text("code"), Some(2));
    until_stopped(&mut process);
    process.kill().unwrap();
    process.wait().unwrap();
    let registered = server.ask("devices");
    let identity = device.open(&url);
    assert_ne!(registered, id(&identity));
    let unfinished = identity.access_token().await;
    assert!(matches!(unfinished, Err(IdentityError::PairingUnfinished)));
    identity.resume().await.unwrap().unwrap();
    assert_eq!(registered, id(&identity));
    assert_accepted(&url, &identity).await;

    let revoked = identity.installation().unwrap();
    server.ask(&format!("revoke {}", revoked.device_id.as_str()));
    identity.reject_token(&identity.access_token().await.unwrap());
    let refused = identity.access_token().await;
    assert!(matches!(refused, Err(IdentityError::Revoked)));

    // The server knows no device of this machine now, so the first request meets its fence.
    identity.pair(&server.text("code")).await.unwrap();
    assert_eq!(server.ask("devices"), id(&identity));
    assert_accepted(&url, &identity).await;

    let identity = Arc::new(identity);
    let greeted = transport(&identity).connect(Count::new(0).unwrap()).await;
    assert_eq!(greeted, Ok(()));
}

async fn assert_accepted(url: &str, identity: &Identity) {
    let token = identity.access_token().await.unwrap();
    let request = Request {
        path: "/byok/messages",
        token: Some(&token),
        body: Some(r#"{"messages":[]}"#),
        deadline: Duration::from_secs(15),
        max_answer_bytes: 1000,
    };
    let answer = Client::new(url).unwrap().send(&request).await;
    assert_eq!(answer.unwrap().status, 200);
}
