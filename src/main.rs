#![allow(unused_imports)]
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::Mutex;

#[derive(Debug)]
struct ParsedCommand {
    command: String,
    args: Vec<String>,
}

fn parse_command(command: &[u8]) -> ParsedCommand {
    let command_with_args = String::from_utf8(command.to_vec()).unwrap();
    println!("command_with_args: {}", command_with_args);
    // the redis command is encoded in resp bulk string format
    // $<length>\r\n<command>\r\n
    // $<length>\r\n<arg1>\r\n$<length>\r\n<arg2>\r\n...
    // $<length>\r\n<argN>\r\n
    // the command is the first argument
    // the args are the remaining arguments
    // the length is the length of the command and args
    // the command and args are encoded in utf-8
    // collect the even numbered elements as the command
    let mut command = String::new();
    let mut args = Vec::new();

    let parts = command_with_args.split_whitespace();

    for (i, part) in parts.enumerate() {
        if i == 0 || i == 1 {
            continue;
        } else if i == 2 {
            command = part.to_string();
        } else if i % 2 == 0 {
            args.push(part.to_string());
        }
    }

    ParsedCommand { command, args }
}

#[derive(Debug)]
struct DatabaseItem {
    value: String,
    expires_at: Option<u128>,
}

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    let db = Arc::new(Mutex::new(HashMap::new()));

    for stream in listener.incoming() {
        match stream {
            Ok(mut _stream) => {
                println!("accepted new connection");

                let db_clone = db.clone();
                tokio::spawn(async move {
                    let mut buf: [u8; 256] = [0; 256];

                    while let Ok(_) = _stream.read(&mut buf) {
                        let parsed_command = parse_command(&buf);
                        println!("parsed command: {:?}", parsed_command);

                        match parsed_command.command.to_lowercase().as_str() {
                            "ping" => {
                                _stream.write_all(b"+PONG\r\n").unwrap();
                            }
                            "echo" => {
                                let arg = parsed_command.args.first().unwrap();
                                let response = format!("+{}\r\n", arg);
                                _stream.write_all(response.as_bytes()).unwrap();
                            }
                            "set" => {
                                let mut args_iter = parsed_command.args.iter();
                                let key = args_iter.next().unwrap();
                                let value = args_iter.next().unwrap();

                                let has_expiration = match args_iter.next() {
                                    Some(arg) => arg.to_lowercase() == "px",
                                    _ => false,
                                };

                                let expires_at = match has_expiration {
                                    true => {
                                        let expires_at = args_iter.next().unwrap();
                                        let now = SystemTime::now();
                                        let expires_at =
                                            now.duration_since(UNIX_EPOCH).unwrap().as_millis()
                                                + expires_at.parse::<u128>().unwrap();

                                        Some(expires_at)
                                    }
                                    false => None,
                                };

                                db_clone.lock().await.insert(
                                    key.clone(),
                                    DatabaseItem {
                                        value: value.clone(),
                                        expires_at,
                                    },
                                );

                                let response = format!("+OK\r\n");
                                _stream.write_all(response.as_bytes()).unwrap();
                            }
                            "get" => {
                                let key = parsed_command.args.first().unwrap();

                                let response = match db_clone.lock().await.get(key) {
                                    Some(value) => {
                                        let now = SystemTime::now();
                                        let now =
                                            now.duration_since(UNIX_EPOCH).unwrap().as_millis();
                                        if value.expires_at.is_some()
                                            && value.expires_at.unwrap() < now
                                        {
                                            db_clone.lock().await.remove(key);
                                            format!("$-1\r\n")
                                        } else {
                                            format!("+{}\r\n", value.value)
                                        }
                                    }
                                    None => format!("$-1\r\n"),
                                };

                                println!("key: {key}: value {response}");

                                _stream.write_all(response.as_bytes()).unwrap();
                            }
                            _ => {}
                        }
                    }
                });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
