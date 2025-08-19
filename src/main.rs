#![allow(unused_imports)]
use std::io::{Read, Write};
use std::net::TcpListener;

#[derive(Debug)]
struct ParsedCommand {
    command: String,
    args: Vec<String>,
}

fn parse_command(command: &[u8]) -> ParsedCommand {
    let command_with_args = String::from_utf8(command.to_vec()).unwrap();
    // the redis command is encoded in resp bulk string format
    // $<length>\r\n<command>\r\n
    // $<length>\r\n<arg1>\r\n$<length>\r\n<arg2>\r\n...
    // $<length>\r\n<argN>\r\n
    // the command is the first argument
    // the args are the remaining arguments
    // the length is the length of the command and args
    // the command and args are encoded in utf-8
    let mut split_command = command_with_args.split_whitespace();
    let command = split_command.next().unwrap().to_string();
    let args = split_command.skip(1).map(|s| s.to_string()).collect();

    ParsedCommand { command, args }
}

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    for stream in listener.incoming() {
        match stream {
            Ok(mut _stream) => {
                println!("accepted new connection");

                tokio::spawn(async move {
                    let mut buf: [u8; 256] = [0; 256];

                    while let Ok(_) = _stream.read(&mut buf) {
                        let parsed_command = parse_command(&buf);
                        println!("parsed command: {:?}", parsed_command);
                        _stream.write_all(b"+PONG\r\n").unwrap();
                        match parsed_command.command.to_lowercase().as_str() {
                            "ping" => {
                                _stream.write_all(b"+PONG\r\n").unwrap();
                            }
                            "echo" => {
                                let arg = parsed_command.args.first().unwrap();
                                let response = format!("+{}\r\n", arg);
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
