#![allow(unused_imports)]
use std::io::{Read, Write};
use std::net::TcpListener;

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
                        _stream.write_all(b"+PONG\r\n").unwrap();
                    }
                });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
