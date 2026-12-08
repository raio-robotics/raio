//! The part of HTTP/1.1 that the API needs: one request per connection, no request body, and a
//! JSON answer whose length is given, after which the server closes the connection.

use std::io::{self, Read, Write};

/// The longest request head the server reads; the API's requests are far shorter.
const MAX_HEAD: usize = 8 * 1024;

/// A request's method and path.
#[derive(PartialEq, Debug)]
pub(super) struct Request {
    pub method: String,
    pub path: String,
}

/// Read a request's head, up to the blank line that ends it.
pub(super) fn read_request(socket_stream: &mut impl Read) -> io::Result<Request> {
    let mut request_head = Vec::new();
    let mut next_byte = [0];
    while !request_head.ends_with(b"\r\n\r\n") {
        if request_head.len() == MAX_HEAD {
            return Err(invalid("request head too long"));
        }
        if socket_stream.read(&mut next_byte)? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        request_head.push(next_byte[0]);
    }
    let request_head =
        std::str::from_utf8(&request_head).map_err(|_| invalid("request head is not UTF-8"))?;
    let request_line = request_head.lines().next().unwrap_or_default();
    let mut request_line_words = request_line.split(' ');
    match (
        request_line_words.next(),
        request_line_words.next(),
        request_line_words.next(),
    ) {
        (Some(method), Some(path), Some(version)) if version.starts_with("HTTP/1.") => {
            Ok(Request {
                method: method.to_string(),
                path: path.to_string(),
            })
        }
        _ => Err(invalid("malformed request line")),
    }
}

/// Write a JSON answer with this status code.
pub(super) fn write_response(
    socket_stream: &mut impl Write,
    status_code: u16,
    response_body: &[u8],
) -> io::Result<()> {
    let reason_phrase = match status_code {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        500 => "Internal Server Error",
        _ => unreachable!("the server sends no status code {status_code}"),
    };
    let response_head = format!(
        "HTTP/1.1 {status_code} {reason_phrase}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        response_body.len()
    );
    socket_stream.write_all(&[response_head.as_bytes(), response_body].concat())
}

/// Write a request without a body, asking the server to close the connection after answering.
pub(super) fn write_request(
    socket_stream: &mut impl Write,
    method: &str,
    path: &str,
) -> io::Result<()> {
    let request_head = format!(
        "{method} {path} HTTP/1.1\r\nHost: raio\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    socket_stream.write_all(request_head.as_bytes())
}

/// Read an answer until the server closes the connection; return its status code and body.
pub(super) fn read_response(socket_stream: &mut impl Read) -> io::Result<(u16, Vec<u8>)> {
    let mut response_bytes = Vec::new();
    socket_stream.read_to_end(&mut response_bytes)?;
    let head_length = (response_bytes.windows(4))
        .position(|four_bytes| four_bytes == b"\r\n\r\n")
        .ok_or_else(|| invalid("answer ended before its head"))?;
    let response_head = std::str::from_utf8(&response_bytes[..head_length])
        .map_err(|_| invalid("answer head is not UTF-8"))?;
    let status_code = (response_head.split(' ').nth(1))
        .and_then(|status_word| status_word.parse().ok())
        .ok_or_else(|| invalid("malformed status line"))?;
    Ok((status_code, response_bytes[head_length + 4..].to_vec()))
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_written_by_the_client_is_read_by_the_server() {
        let mut written_bytes = Vec::new();
        write_request(&mut written_bytes, "POST", "/shutdown").unwrap();
        let shutdown_request = read_request(&mut written_bytes.as_slice()).unwrap();
        assert_eq!(shutdown_request.method, "POST");
        assert_eq!(shutdown_request.path, "/shutdown");
    }

    #[test]
    fn an_answer_written_by_the_server_is_read_by_the_client() {
        let mut written_bytes = Vec::new();
        write_response(&mut written_bytes, 404, br#"{"error": "no such path"}"#).unwrap();
        let (status_code, response_body) = read_response(&mut written_bytes.as_slice()).unwrap();
        assert_eq!(status_code, 404);
        assert_eq!(response_body, br#"{"error": "no such path"}"#);
    }

    #[test]
    fn a_request_without_an_http_version_is_refused() {
        let read_error = read_request(&mut &b"GET /app\r\n\r\n"[..]).unwrap_err();
        assert_eq!(read_error.kind(), io::ErrorKind::InvalidData);
    }
}
