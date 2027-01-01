use mio::{Events, Interest, Poll, Token};
use mio::net::{TcpListener, TcpStream};
use std::io::{self, Read, Write};
use std::collections::{VecDeque, HashMap};
use std::time::{Instant, Duration};

const LISTENER: Token = Token(0);
const NULL_BULK: &[u8] = b"$-1\r\n";
const EMPTY_ARRAY: &[u8] = b"*0\r\n";

const WRONG_TYPE: &[u8] = b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

enum RedisValue {
    String(Vec<u8>),
    List(VecDeque<Vec<u8>>),
}

struct Entry {
    value: RedisValue,
    expires_at: Option<Instant>,
}

// encode an integer into a RESP response
fn encode_integer(value: usize) -> Vec<u8> {
    format!(":{}\r\n", value).into_bytes()
}

// encode a string into a RESP response
fn encode_bulk_string(value: &[u8]) -> Vec<u8> {
    let mut response = format!("${}\r\n", value.len()).into_bytes();

    response.extend_from_slice(value);
    response.extend_from_slice(b"\r\n");

    response
}

fn encode_start_array(value: usize) -> Vec<u8> {
    format!("*{}\r\n", value).into_bytes()
    
}

fn encode_blpop_response(key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut response = encode_start_array(2);

    response.extend(encode_bulk_string(key));
    response.extend(encode_bulk_string(value));

    response
}

// returns tuple containing number of elements and remaining string 
fn read_header(input: &[u8], prefix: u8) -> Option<(usize, &[u8])> {
    let stripped = input.strip_prefix(&[prefix])?;

    let first_occur = stripped.windows(2).position(|window| window == b"\r\n")?;

    // contains bytes representing "1". convert to string "1" . convert to 1
    let num_bytes_sliced = &stripped[..first_occur];
    let num_bytes_str = std::str::from_utf8(num_bytes_sliced).ok()?;
    let num_bytes: usize = num_bytes_str.parse().ok()?;

    let remaining = &stripped[first_occur+2..];
    Some((num_bytes, remaining))

}

// returns tuple containing two byte slices: 1) extracted message; 2) remaining
fn read_bulk_string(input: &[u8]) -> Option<(&[u8], &[u8])> {
    let (length, remaining) = read_header(input, b'$')?;
    let message = remaining.get(..length)?;
    let remaining = remaining[length..].strip_prefix(b"\r\n")?;

    Some((message, remaining))    
}

// takes a RESP string and returns a tuple containing the vector of each command and the remaining bytes 
// remaining bytes is empty if there is only one command in the command string 
fn parse_command(input: &[u8]) -> Option<(Vec<&[u8]>, &[u8])> {
    let (num_elements, mut remaining) = read_header(input, b'*')?;

    let mut elements = Vec::new();

    for _ in 0..num_elements {
        let (element, rest) = read_bulk_string(remaining)?;
        elements.push(element);
        remaining = rest;
    }
    
    Some((elements, remaining))
}

fn parse_index(bytes: &[u8]) -> Option<i64> {
    let string = std::str::from_utf8(bytes).ok()?;
    let index = string.parse().ok()?;

    Some(index)
}


fn try_blpop(store: &mut HashMap<Vec<u8>, Entry>, key: &[u8]) -> Option<Vec<u8>> {
    // Attempt to address the BLOP received. Returns None if there is nothing to remove, or the encoded response if there is
    let entry = store.get_mut(key)?;

    // Check that the value is a list
    let RedisValue::List(list) = &mut entry.value else {
        return Some(
            b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_vec()
        );
    };

    // Remove the first element
    let first_element = list.pop_front()?;

    // Delete the key if the list is empty
    if list.is_empty() {
        store.remove(key);
    }

    // Return the key and removed element
    Some(encode_blpop_response(key, &first_element))
}

fn dispatch_command(
    elements: &[&[u8]],
    store: &mut HashMap<Vec<u8>, Entry>,
    waiting_clients: &mut HashMap<Vec<u8>, VecDeque<Token>>,
    token: Token,
) -> Option<Vec<u8>> {
    match elements {
        [command, key, _timeout] if command.eq_ignore_ascii_case(b"BLPOP") => {
            // Handle BLPOP
            // Element was available to pop 
            if let Some(response) = try_blpop(store, key) {
                return Some(response);
            }

            // Register the client as waiting
            waiting_clients.entry(key.to_vec()).or_default().push_back(token);

            None
        }

        _ => {
            Some(handle_command(elements, store))
        }
    }

}


fn handle_command(elements: &[&[u8]], store: &mut HashMap<Vec<u8>, Entry>) -> Vec<u8> {
    match elements {
    [command] if command.eq_ignore_ascii_case(b"PING") => {
        // Handle PING
        b"+PONG\r\n".to_vec()
    }

    [command, message] if command.eq_ignore_ascii_case(b"ECHO") => {
        // Handle ECHO
        encode_bulk_string(message)
    }

    [command, key, value] if command.eq_ignore_ascii_case(b"SET") => {
        // Handle SET
        let entry = Entry {
            value: RedisValue::String(value.to_vec()),
            expires_at: None,
        };
        store.insert(key.to_vec(), entry);
        b"+OK\r\n".to_vec()
    }

    [command, key] if command.eq_ignore_ascii_case(b"GET") => {
        // Handle GET
        match store.get(*key) {
            Some(entry) => {
                if entry.expires_at.is_some_and(|expiration| expiration <= Instant::now()) {
                    store.remove(*key);
                    b"$-1\r\n".to_vec()
                }
                else {
                    match &entry.value {
                        RedisValue::String(value) => {
                            encode_bulk_string(value)
                        }
                        RedisValue::List(_) => {
                            b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_vec()
                        }
                    }
                }
            }
            None => {
                b"$-1\r\n".to_vec()
            }
        }
    }

    [command, key, value, expiry_token, time] if command.eq_ignore_ascii_case(b"SET") => {
        // Handle SET with expiry 

        //convert time to integer
        let Ok(time_str) = std::str::from_utf8(time) else {
            return b"-ERR invalid expire time\r\n".to_vec();
        };
        let Ok(time) = time_str.parse::<u64>() else {
            return b"-ERR invalid expire time\r\n".to_vec();
        };
           
        let now = Instant::now();
        let duration = match *expiry_token {
            token if token.eq_ignore_ascii_case(b"PX") => {
                Duration::from_millis(time)
            }
            token if token.eq_ignore_ascii_case(b"EX") => {
                Duration::from_secs(time)
            }
            _ => return b"-ERR syntax error\r\n".to_vec(),
        };

        let expiration = now + duration;

        let entry = Entry {
            value: RedisValue::String(value.to_vec()),
            expires_at: Some(expiration),
        };

        store.insert(key.to_vec(), entry);
        b"+OK\r\n".to_vec()
    }

    [command, key, values @ ..] if command.eq_ignore_ascii_case(b"RPUSH") => {
        // Handle RPUSH
        match store.get_mut(*key) {
            Some(entry) => {
                match &mut entry.value {
                    RedisValue::String(_) => {
                        // Value is a string
                        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_vec()
                    }
                    RedisValue::List(list) => {
                        // Value is a list
                        for value in values {
                            list.push_back(value.to_vec());
                        }
                        encode_integer(list.len())
                        
                    }
                }
            }
            None => {
                // key doesn't exist
                let mut elements = VecDeque::new();
                for value in values {
                    elements.push_back(value.to_vec());
                }
                
                let elements_len = elements.len();
                let entry = Entry {
                    value: RedisValue::List(elements),
                    expires_at: None,
                };

                store.insert(key.to_vec(), entry);
                encode_integer(elements_len)
            }
        }
        
    }

    [command, key, start_bytes, end_bytes] if command.eq_ignore_ascii_case(b"LRANGE") => { 
        // Handle LRANGE
        match store.get_mut(*key) {
            Some(entry) => {
                //let start = parse_index(start_bytes);
                let Some(mut start) = parse_index(start_bytes) else {
                    return b"-ERR invalid index\r\n".to_vec();
                };
                let Some(mut end) = parse_index(end_bytes) else {
                    return b"-ERR invalid index\r\n".to_vec();
                };

                match &mut entry.value {
                    RedisValue::String(_) => {
                        b"*0\r\n".to_vec()
                    }
                    RedisValue::List(list) => {
                        // Value is a list
                        let list_len = list.len() as i64;

                        // negative indexes support
                        if start < 0 {
                            start = list_len + start;
                        }

                        if end < 0 {
                            end = list_len + end;
                        }

                        start = start.max(0);

                        if start >= list_len || start > end {
                            b"*0\r\n".to_vec()
                        }
                        else {
                            if end >= list_len {
                                end = list_len-1;
                            }
                            // return all elements in that range
                            let start = start as usize;
                            let end = end as usize;
                            
                            let num_elements = end - start + 1;
                            let mut return_message = encode_start_array(num_elements);
                            for count in start..=end {
                                if let Some(element) = list.get(count) {
                                    return_message.extend(encode_bulk_string(element));
                                }
                            }
                            return_message
                        } 
                    }
                }
            }

            None => {
                b"*0\r\n".to_vec()
            }
        }
    }

    [command, key, values @ ..] if command.eq_ignore_ascii_case(b"LPUSH") => {
        // Handle LPUSH
        match store.get_mut(*key) {
            Some(entry) => {
                match &mut entry.value {
                    RedisValue::String(_) => {
                        // Value is a string
                        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_vec()
                    }
                    RedisValue::List(list) => {
                        // Value is a list
                        for value in values {
                            list.push_front(value.to_vec());
                        }
                        encode_integer(list.len())
                        
                    }
                }
            }
            None => {
                // key doesn't exist
                let mut elements = VecDeque::new();
                for value in values {
                    elements.push_front(value.to_vec());
                }
                
                let elements_len = elements.len();
                let entry = Entry {
                    value: RedisValue::List(elements),
                    expires_at: None,
                };

                store.insert(key.to_vec(), entry);
                encode_integer(elements_len)
            }
        }
    }

    [command, key] if command.eq_ignore_ascii_case(b"LLEN") => {
        // Handle LLEN
        match store.get_mut(*key) {
            Some(entry) => {
                match &mut entry.value {
                    RedisValue::String(_) => {
                        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_vec()
                    }
                    RedisValue::List(list) => {
                        encode_integer(list.len())
                    }
                }
            }
            None => {
                encode_integer(0)
            }
        }

    }

    [command, key] if command.eq_ignore_ascii_case(b"LPOP") => {
        // Handle LPOP
        let Some(entry) = store.get_mut(*key) else {
            return b"$-1\r\n".to_vec();
        };
        
        let RedisValue::List(list) = &mut entry.value else {
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_vec();
        };

        let response = match list.pop_front() {
            Some(first_element) => encode_bulk_string(&first_element),
            None => b"$-1\r\n".to_vec(),
        };

        if list.is_empty() {
            store.remove(*key);
        }

        response
    }

    [command, key, remove_count] if command.eq_ignore_ascii_case(b"LPOP") => {
        // Handle LPOP
        let Some(entry) = store.get_mut(*key) else {
            return b"$-1\r\n".to_vec();
        };
        
        let RedisValue::List(list) = &mut entry.value else {
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_vec();
        };

        let Some(mut remove_count) = parse_index(remove_count) else {
            return b"-ERR invalid index\r\n".to_vec();
        };

        let list_len = list.len() as i64;

        if remove_count > list_len {
            remove_count = list_len;
        }

        let mut response = encode_start_array(remove_count as usize);

        for _ in 0..remove_count {
            if let Some(element) = list.pop_front() {
                response.extend(encode_bulk_string(&element));
            }
        }       

        if list.is_empty() {
            store.remove(*key);
        }

        response
    }

    _ => {
        // Handle unsupported commands or arguments
        b"-ERR unknown command or wrong number of arguments\r\n".to_vec()
    }
}


}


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
    let mut store: HashMap<Vec<u8>, Entry> = HashMap::new();

    // waiting_clients -> (name of list, queue of clients waiting for that list)
    let mut waiting_clients: HashMap<Vec<u8>, VecDeque<Token>> = HashMap::new();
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
                            Ok((mut stream, _address)) => {
                                // assign client a token
                                let client_token = Token(next_token);
                                next_token += 1;

                                // register connection with mio
                                poll.registry().register(&mut stream, client_token, Interest::READABLE)?;

                                // store connection in hashmap
                                clients.insert(client_token, stream);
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
                                    let mut input = &buffer[..n];

                                    while let Some((elements, remaining)) = parse_command(input) {
                                        let response = dispatch_command(&elements, &mut store, &mut waiting_clients, token);
                                        if let Some(response) = response {
                                            stream.write_all(&response).unwrap();
                                        }
                                        else {
                                            break;
                                        }
                                        input = remaining;
                                    }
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
                }
            }
        }
    }
}