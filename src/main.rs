use mio::{Events, Interest, Poll, Token};
use mio::net::{TcpListener, TcpStream};
use std::io::{self, Read, Write};
use std::collections::HashMap;

const LISTENER: Token = Token(0);

fn main() -> io::Result<()> {
    let mut poll = Poll::new()?;
    let mut events = Events::with_capacity(128);
    let address = "127.0.0.1:6379".parse().unwrap();
    let mut listener = TcpListener::bind(address)?;

    // register the listener with Mio
    poll.registry().register(
        &mut listener,
        LISTENER,
        Interest::READABLE,
    )?;

    let mut clients: HashMap<Token, TcpStream> = HashMap::new();
    let mut next_token = 1;

    loop {
        // wait for events
        poll.poll(&mut events, None)?;

        for event in &events {
            match event.token() {
                LISTENER => {
                    // Someone wants to connect
                    loop {
                        match listener.accept() {
                            Ok((mut stream, address)) => {
                                // assign client a token
                                let client_token = Token(next_token);
                                next_token += 1;

                                // register connection with mio
                                poll.registry().register(&mut stream, client_token, Interest::READABLE)?;

                                // store connection in hashmap
                                clients.insert(client_token, stream);

                                println!("New connection from {}", address);
                            }
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                            Err(e) => {
                                eprintln!("Error: {}", e);
                                break;
                            }
                        }
                    }
                }
                token => {
                    // An existing client has activity
                    if let Some(stream) = clients.get_mut(&token) {
                        // Read from stream
                        let mut buffer = [0u8; 512];

                        loop {
                            match stream.read(&mut buffer) {
                                Ok(0) => {
                                    // Client disconnected
                                    // Break out of the loop
                                    clients.remove(&token);
                                    break;
                                }
                                Ok(n) => {
                                    // Print the received message
                                    stream.write_all(b"+PONG\r\n").unwrap();
                                }
                                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                                    // Client is still connected but has nothing else to send
                                    break;
                                }
                                Err(e) => {
                                    // Print error and break
                                    eprintln!("Error: {}", e);
                                    clients.remove(&token);
                                    break;
                                }
                            }
                        }
                    }

                    println!("Activity from {:?}", token);
                }
            }
        }
    }
}