//! somer-mcp started the way an assistant starts it: replies, and only
//! replies, on standard output, one JSON message per line.

use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};

use serde_json::Value;

#[test]
fn replies_go_to_stdout_one_json_message_per_line() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_somer-mcp"))
        .env("SOMER_TOKEN", "token-for-the-test")
        .env("SOMER_SERVER", "http://127.0.0.1:9")
        .env("RUST_LOG", "somer_mcp=debug")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start somer-mcp");
    let mut input = child.stdin.take().unwrap();
    writeln!(
        input,
        r#"{{"jsonrpc":"2.0","id":1,"method":"initialize","params":{{}}}}"#
    )
    .unwrap();
    writeln!(
        input,
        r#"{{"jsonrpc":"2.0","method":"notifications/initialized"}}"#
    )
    .unwrap();
    writeln!(input, r#"{{"jsonrpc":"2.0","id":2,"method":"tools/list"}}"#).unwrap();
    writeln!(input, "this is not JSON").unwrap();
    writeln!(input, r#"{{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{{"name":"list_jobs","arguments":{{}}}}}}"#).unwrap();
    drop(input);

    let replies: Vec<Value> = BufReader::new(child.stdout.take().unwrap())
        .lines()
        .map(|line| {
            serde_json::from_str(&line.unwrap()).expect("every stdout line is a JSON message")
        })
        .collect();
    assert!(child.wait().unwrap().success());
    assert_eq!(replies.len(), 4, "{replies:?}");
    assert_eq!(replies[0]["result"]["serverInfo"]["name"], "somer-mcp");
    assert!(replies[1]["result"]["tools"].as_array().unwrap().len() >= 8);
    assert_eq!(replies[2]["error"]["code"], -32700);
    // Nothing listens on port 9: the tool fails, and says where it looked.
    assert_eq!(replies[3]["result"]["isError"], true);
    assert!(
        replies[3]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("127.0.0.1:9")
    );
}

#[test]
fn it_will_not_start_without_a_token() {
    let output = Command::new(env!("CARGO_BIN_EXE_somer-mcp"))
        .env_remove("SOMER_TOKEN")
        .stdin(Stdio::null())
        .output()
        .expect("run somer-mcp");
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("SOMER_TOKEN"));
}
