#![allow(unused_imports)]
use std::collections::HashMap;
use std::fmt::format;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::usize;
use tokio::sync::Mutex;
use tokio::time::sleep;

#[derive(Debug)]
struct ParsedCommand {
    command: String,
    args: Vec<String>,
}

#[derive(Debug, Clone)]
struct StreamEntry {
    entry_millis: i128,
    entry_sequence: i128,
    values: Vec<(String, String)>,
}

#[derive(Debug, Clone)]
enum StoredValue {
    String(String),
    StringList(Vec<String>),
    Stream(Vec<StreamEntry>),
}

#[derive(Debug)]
struct DatabaseItem {
    value: StoredValue,
    expires_at: Option<u128>,
}

fn parse_command(buffer: &[u8]) -> Option<ParsedCommand> {
    let data = String::from_utf8_lossy(buffer);
    let data = data.trim_end_matches('\0'); // Remove null bytes from buffer

    if data.is_empty() {
        return None;
    }

    println!("Received data: {:?}", data);

    // RESP2 Array format: *<count>\r\n$<len>\r\n<data>\r\n$<len>\r\n<data>\r\n...
    if !data.starts_with('*') {
        println!("Error: Expected start of RESP2 array (*)");
        return None;
    }

    let lines: Vec<&str> = data.split("\r\n").collect();
    if lines.len() < 2 {
        println!("Error: Incomplete RESP2 message");
        return None;
    }

    // Parse array count
    let array_count = match lines[0][1..].parse::<usize>() {
        Ok(count) => count,
        Err(_) => {
            println!("Error: Invalid array count");
            return None;
        }
    };

    let mut command_parts = Vec::new();
    let mut line_idx = 1;

    for _ in 0..array_count {
        if line_idx >= lines.len() {
            println!("Error: Incomplete RESP2 array");
            return None;
        }

        // Expect bulk string: $<length>
        if !lines[line_idx].starts_with('$') {
            println!("Error: Expected bulk string ($)");
            return None;
        }

        let length = match lines[line_idx][1..].parse::<usize>() {
            Ok(len) => len,
            Err(_) => {
                println!("Error: Invalid bulk string length");
                return None;
            }
        };

        line_idx += 1;
        if line_idx >= lines.len() {
            println!("Error: Missing bulk string data");
            return None;
        }

        let data = lines[line_idx];
        if data.len() != length {
            println!("Error: Bulk string length mismatch");
            return None;
        }

        command_parts.push(data.to_string());
        line_idx += 1;
    }

    if command_parts.is_empty() {
        return None;
    }

    let command = command_parts[0].clone();
    let args = command_parts[1..].to_vec();

    Some(ParsedCommand { command, args })
}

fn handle_ping(stream: &mut TcpStream) {
    stream.write_all(b"+PONG\r\n").unwrap();
}

fn handle_echo(stream: &mut TcpStream, command: &ParsedCommand) {
    let arg = command.args.first().unwrap();
    let response = format!("${}\r\n{}\r\n", arg.len(), arg);
    stream.write_all(response.as_bytes()).unwrap();
}

async fn handle_set(
    stream: &mut TcpStream,
    command: &ParsedCommand,
    db: &mut Arc<Mutex<HashMap<String, DatabaseItem>>>,
) {
    let mut args_iter = command.args.iter();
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
            let expires_at = now.duration_since(UNIX_EPOCH).unwrap().as_millis()
                + expires_at.parse::<u128>().unwrap();

            Some(expires_at)
        }
        false => None,
    };

    db.lock().await.insert(
        key.clone(),
        DatabaseItem {
            value: StoredValue::String(value.clone()),
            expires_at,
        },
    );

    let response = format!("+OK\r\n");
    stream.write_all(response.as_bytes()).unwrap();
}

async fn handle_get(
    stream: &mut TcpStream,
    command: &ParsedCommand,
    db: &mut Arc<Mutex<HashMap<String, DatabaseItem>>>,
) {
    let key = command.args.first().unwrap();

    let response = {
        let mut db = db.lock().await;
        match db.get(key) {
            Some(value) => {
                let now = SystemTime::now();
                let now = now.duration_since(UNIX_EPOCH).unwrap().as_millis();
                if value.expires_at.is_some() && value.expires_at.unwrap() < now {
                    db.remove(key);
                    format!("$-1\r\n")
                } else {
                    match &value.value {
                        StoredValue::String(value) => {
                            format!("${}\r\n{}\r\n", value.len(), value)
                        }
                        _ => {
                            "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
                                .to_string()
                        }
                    }
                }
            }
            None => format!("$-1\r\n"),
        }
    };

    println!("key: {key}: value {response}");

    stream.write_all(response.as_bytes()).unwrap();
}

async fn handle_push(
    stream: &mut TcpStream,
    command: &ParsedCommand,
    db: &mut Arc<Mutex<HashMap<String, DatabaseItem>>>,
) {
    let command_name = command.command.clone();

    let mut args_iter = command.args.iter();
    let key = args_iter.next().unwrap();

    let response = {
        let mut db = db.lock().await;
        if db.get(key).is_none() {
            db.insert(
                key.clone(),
                DatabaseItem {
                    value: StoredValue::StringList(Vec::new()),
                    expires_at: None,
                },
            );
        }

        let db_item = db.get_mut(key).unwrap();
        let mut list_len = 0;

        if let StoredValue::StringList(list) = &mut db_item.value {
            while let Some(value) = args_iter.next() {
                if command_name.to_lowercase().as_str() == "rpush" {
                    list.push(value.clone());
                } else {
                    list.insert(0, value.clone());
                }
            }

            list_len = list.len();
        }

        format!(":{}\r\n", list_len)
    };

    stream.write_all(response.as_bytes()).unwrap();
}

async fn handle_lrange(
    stream: &mut TcpStream,
    command: &ParsedCommand,
    db: &mut Arc<Mutex<HashMap<String, DatabaseItem>>>,
) {
    let mut args_iter = command.args.iter();
    let key = args_iter.next().unwrap();

    let mut start_index: i64 = args_iter.next().unwrap().parse().unwrap();

    let mut stop_index: i64 = args_iter.next().unwrap().parse().unwrap();

    let response = {
        let db = db.lock().await;
        let db_item = db.get(key);

        match db_item {
            None => format!("*0\r\n"),
            Some(db_item) => match &db_item.value {
                StoredValue::StringList(string_list) => {
                    let string_list_len = string_list.len() as i64;

                    if start_index < 0 {
                        start_index = string_list_len + start_index;

                        if start_index < 0 {
                            start_index = 0;
                        }
                    }

                    if stop_index < 0 {
                        stop_index = string_list_len + stop_index;

                        if stop_index < 0 {
                            stop_index = 0;
                        }
                    }

                    if start_index >= string_list_len {
                        format!("*0\r\n")
                    } else if start_index > stop_index {
                        format!("*0\r\n")
                    } else {
                        // include the end endex
                        if stop_index < string_list_len {
                            stop_index += 1;
                        } else if stop_index >= string_list_len {
                            stop_index = string_list_len;
                        }

                        let elements = &string_list[start_index as usize..stop_index as usize];

                        let mut concatenated = String::new();
                        for ele in elements {
                            concatenated
                                .push_str(format!("${}\r\n{}\r\n", ele.len(), ele).as_str());
                        }

                        format!("*{}\r\n{}", elements.len(), concatenated)
                    }
                }
                _ => format!("*0\r\n"),
            },
        }
    };

    stream.write_all(response.as_bytes()).unwrap();
}

async fn handle_llen(
    stream: &mut TcpStream,
    command: &ParsedCommand,
    db: &mut Arc<Mutex<HashMap<String, DatabaseItem>>>,
) {
    let key = command.args.first().unwrap();

    let response = {
        let db = db.lock().await;
        let db_item = db.get(key);
        match db_item {
            None => format!(":0\r\n"),
            Some(db_item) => match &db_item.value {
                StoredValue::StringList(list) => {
                    format!(":{}\r\n", list.len())
                }
                _ => format!(":0\r\n"),
            },
        }
    };

    stream.write_all(response.as_bytes()).unwrap();
}

async fn handle_lpop(
    stream: &mut TcpStream,
    command: &ParsedCommand,
    db: &mut Arc<Mutex<HashMap<String, DatabaseItem>>>,
) {
    let mut args_iter = command.args.iter();
    let key = args_iter.next().unwrap();
    let count = match args_iter.next() {
        None => 1,
        Some(arg) => match arg.parse::<usize>() {
            Ok(count) => match count {
                0 => 1,
                _ => count,
            },
            Err(_) => 1,
        },
    };

    let mut removed_values = Vec::new();

    let response = {
        let mut db = db.lock().await;
        let db_item = db.get_mut(key);
        match db_item {
            None => format!("$-1\r\n"),
            Some(db_item) => match &mut db_item.value {
                StoredValue::StringList(list) => {
                    for _ in 0..count {
                        let removed_value = list.remove(0);
                        removed_values.push(removed_value);
                    }

                    if removed_values.is_empty() {
                        format!("$-1\r\n")
                    } else if removed_values.len() == 1 {
                        format!("${}\r\n{}\r\n", removed_values[0].len(), removed_values[0])
                    } else {
                        let concatenated = removed_values
                            .iter()
                            .map(|value| format!("${}\r\n{}\r\n", value.len(), value))
                            .collect::<Vec<String>>()
                            .join("");
                        format!("*{}\r\n{}", removed_values.len(), concatenated)
                    }
                }
                _ => format!("$-1\r\n"),
            },
        }
    };

    stream.write_all(response.as_bytes()).unwrap();
}

async fn handle_blpop(
    stream: &mut TcpStream,
    command: &ParsedCommand,
    db: &mut Arc<Mutex<HashMap<String, DatabaseItem>>>,
) {
    let mut args_iter = command.args.iter();
    let key = args_iter.next().unwrap();

    let timeout_millis = match args_iter.next() {
        None => 0,
        Some(arg) => match arg.parse::<f64>() {
            Ok(timeout_seconds) if timeout_seconds < 0.0 => 0 as u64,
            Ok(timeout_seconds) => (timeout_seconds * 1000.0) as u64,
            Err(_) => 0 as u64,
        },
    };

    let mut should_break = false;
    let popped_item: Option<String> = loop {
        let popped_item = {
            let mut db = db.lock().await;
            let db_item = db.get_mut(key);

            match db_item {
                None => None,
                Some(item) => match &mut item.value {
                    StoredValue::StringList(string_list) => {
                        if string_list.is_empty() {
                            None
                        } else {
                            Some(string_list.remove(0))
                        }
                    }
                    _ => None,
                },
            }
        };

        println!("blpop loop running:: found item {}", popped_item.is_some());

        if popped_item.is_some() {
            break popped_item;
        }

        if should_break {
            break None;
        }

        if timeout_millis == 0 {
            sleep(Duration::from_millis(50)).await;
            println!("in forever waiting mode");
            continue;
        }

        sleep(Duration::from_millis(timeout_millis)).await;
        println!("custom timeout reached, breaking out on the next run");
        should_break = true;
    };

    let response = match popped_item {
        None => format!("$-1\r\n"),
        Some(item) => format!(
            "*2\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
            key.len(),
            key,
            item.len(),
            item
        ),
    };

    stream.write_all(response.as_bytes()).unwrap();
}

async fn handle_type(
    stream: &mut TcpStream,
    command: &ParsedCommand,
    db: &mut Arc<Mutex<HashMap<String, DatabaseItem>>>,
) {
    let key = command.args.first().unwrap();
    let db = db.lock().await;
    let item = db.get(key);

    let response = match item {
        None => "+none\r\n",
        Some(item) => match item.value {
            StoredValue::String(_) => "+string\r\n",
            StoredValue::StringList(_) => "+list\r\n",
            StoredValue::Stream(_) => "+stream\r\n",
        },
    };

    stream.write_all(response.as_bytes()).unwrap();
}

async fn handle_xadd(
    stream: &mut TcpStream,
    command: &ParsedCommand,
    db: &mut Arc<Mutex<HashMap<String, DatabaseItem>>>,
) {
    let mut args_iter = command.args.iter().peekable();
    let stream_key = args_iter.next().unwrap();

    let entry_key = args_iter.next().unwrap();

    let mut entries = Vec::new();
    while let Some(_) = args_iter.peek() {
        entries.push((
            args_iter.next().unwrap().clone(),
            args_iter.next().unwrap().clone(),
        ));
    }

    let mut db = db.lock().await;
    if !db.contains_key(stream_key) {
        db.insert(
            stream_key.clone(),
            DatabaseItem {
                value: StoredValue::Stream(Vec::new()),
                expires_at: None,
            },
        );
    }

    let db_item = db.get_mut(stream_key).unwrap();
    let response = match &mut db_item.value {
        StoredValue::Stream(stream_entries) => {
            match parse_stream_entry_key(entry_key.as_str(), &stream_entries.iter().collect()) {
                Ok((new_entry_millis, new_entry_sequence)) => {
                    stream_entries.push(StreamEntry {
                        entry_millis: new_entry_millis,
                        entry_sequence: new_entry_sequence,
                        values: entries,
                    });

                    let entry_key = format!("{new_entry_millis}-{new_entry_sequence}");
                    format!("${}\r\n{}\r\n", entry_key.len(), entry_key)
                }
                Err(err) => err,
            }
        }
        _ => "-WRONGTYPE expected a stream, found another type\r\n".to_string(),
    };

    stream.write_all(response.as_bytes()).unwrap();
}

fn parse_stream_entry_key(
    key: &str,
    stream_entries: &Vec<&StreamEntry>,
) -> Result<(i128, i128), String> {
    if key == "*" {
        return Ok(generate_full_entry_key(stream_entries));
    }

    let parts: Vec<&str> = key.split("-").collect();
    if parts.len() != 2 {
        return Err(format!(
            "-ERR expected 2 parts but found {}\r\n",
            parts.len()
        ));
    }

    let new_entry_millis = parts
        .first()
        .unwrap()
        .parse::<i128>()
        .map_err(|_| "-ERR Could not convert entry key to millis\r\n".to_string())?;

    if *parts.last().unwrap() == "*" {
        return Ok(generate_partial_entry_key(new_entry_millis, stream_entries));
    }

    let new_entry_sequence = parts
        .last()
        .unwrap()
        .parse::<i128>()
        .map_err(|_| "-ERR Could not convert entry key to sequence\r\n".to_string())?;

    let (last_entry_millis, last_entry_sequence) = match stream_entries.last() {
        Some(StreamEntry {
            entry_millis,
            entry_sequence,
            values: _,
        }) => (entry_millis.clone(), entry_sequence.clone()),
        None => (0 as i128, 0 as i128),
    };

    if (new_entry_millis < 0 || new_entry_sequence < 0)
        || (new_entry_millis == 0 && new_entry_sequence == 0)
    {
        return Err(format!(
            "-ERR The ID specified in XADD must be greater than 0-0\r\n"
        ));
    } else if new_entry_millis < last_entry_millis
        || (new_entry_millis == last_entry_millis && new_entry_sequence <= last_entry_sequence)
    {
        return Err(format!(
            "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n"
        ));
    }

    return Ok((new_entry_millis, new_entry_sequence));
}

fn generate_partial_entry_key(
    entry_millis: i128,
    stream_entries: &Vec<&StreamEntry>,
) -> (i128, i128) {
    let matching_entry = stream_entries
        .iter()
        .find(|elem| elem.entry_millis == entry_millis);

    if matching_entry.is_some() {
        return (entry_millis, matching_entry.unwrap().entry_sequence + 1);
    }

    if entry_millis == 0 {
        return (entry_millis, 1);
    }

    return (entry_millis, 0);
}

fn generate_full_entry_key(stream_entries: &Vec<&StreamEntry>) -> (i128, i128) {
    let time_millis_now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i128;

    let matching_entry = stream_entries
        .iter()
        .find(|elem| elem.entry_millis == time_millis_now);

    let sequence_number = match matching_entry {
        Some(entry) => entry.entry_sequence + 1,
        _ => 0,
    };

    return (time_millis_now, sequence_number);
}

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    let db = Arc::new(Mutex::new(HashMap::new()));

    for stream in listener.incoming() {
        match stream {
            Ok(mut _stream) => {
                println!("accepted new connection");

                let mut db_clone = db.clone();
                tokio::spawn(async move {
                    let mut buf: [u8; 256] = [0; 256];

                    loop {
                        // Clear buffer before reading
                        buf.fill(0);

                        match _stream.read(&mut buf) {
                            Ok(0) => {
                                // Connection closed
                                println!("Connection closed");
                                break;
                            }
                            Ok(bytes_read) => {
                                println!("Read {} bytes", bytes_read);
                                if let Some(parsed_command) = parse_command(&buf[..bytes_read]) {
                                    println!("parsed command: {:?}", parsed_command);

                                    let command = parsed_command.command.to_lowercase();
                                    match command.as_str() {
                                        "ping" => handle_ping(&mut _stream),
                                        "echo" => handle_echo(&mut _stream, &parsed_command),
                                        "set" => {
                                            handle_set(&mut _stream, &parsed_command, &mut db_clone)
                                                .await
                                        }
                                        "get" => {
                                            handle_get(&mut _stream, &parsed_command, &mut db_clone)
                                                .await
                                        }
                                        "rpush" | "lpush" => {
                                            handle_push(
                                                &mut _stream,
                                                &parsed_command,
                                                &mut db_clone,
                                            )
                                            .await
                                        }
                                        "lrange" => {
                                            handle_lrange(
                                                &mut _stream,
                                                &parsed_command,
                                                &mut db_clone,
                                            )
                                            .await
                                        }
                                        "llen" => {
                                            handle_llen(
                                                &mut _stream,
                                                &parsed_command,
                                                &mut db_clone,
                                            )
                                            .await
                                        }
                                        "lpop" => {
                                            handle_lpop(
                                                &mut _stream,
                                                &parsed_command,
                                                &mut db_clone,
                                            )
                                            .await
                                        }
                                        "blpop" => {
                                            handle_blpop(
                                                &mut _stream,
                                                &parsed_command,
                                                &mut db_clone,
                                            )
                                            .await
                                        }
                                        "type" => {
                                            handle_type(
                                                &mut _stream,
                                                &parsed_command,
                                                &mut db_clone,
                                            )
                                            .await
                                        }
                                        "xadd" => {
                                            handle_xadd(
                                                &mut _stream,
                                                &parsed_command,
                                                &mut db_clone,
                                            )
                                            .await
                                        }
                                        _ => {}
                                    }
                                }
                            }
                            Err(e) => {
                                println!("Read error: {}", e);
                                break;
                            }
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
