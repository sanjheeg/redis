#![allow(unused_imports)]
use std::net::TcpListener;
use std::io::{Read, Write};

fn main() { 
    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    for stream in listener.incoming() {
        match stream {
            Ok(mut stream) => {
                let mut buf = [0; 512];
                loop {
                    let bytesRead = stream.read(&mut buf).unwrap();
                    if bytesRead == 0 {
                        break;
                    }
                    stream.write_all(b"+PONG\r\n").unwrap();
                }
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
