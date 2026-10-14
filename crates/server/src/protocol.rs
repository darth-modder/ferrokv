use resp::{Frame, Protocol, encode};

pub(super) fn simple(x: &[u8]) -> Vec<u8> {
    encode(&Frame::SimpleString(x.to_vec()), Protocol::Resp2)
}
pub(super) fn err(x: &[u8]) -> Vec<u8> {
    encode(&Frame::SimpleError(x.to_vec()), Protocol::Resp2)
}
pub(super) fn integer(x: i64) -> Vec<u8> {
    encode(&Frame::Integer(x), Protocol::Resp2)
}
pub(super) fn bulk(x: &[u8]) -> Vec<u8> {
    encode(&Frame::BulkString(Some(x.to_vec())), Protocol::Resp2)
}
pub(super) fn null() -> Vec<u8> {
    encode(&Frame::BulkString(None), Protocol::Resp2)
}
pub(super) fn null_array() -> Vec<u8> {
    encode(&Frame::Array(None), Protocol::Resp2)
}
pub(super) fn arity(x: &str) -> Vec<u8> {
    err(format!("ERR wrong number of arguments for '{x}' command").as_bytes())
}
pub(super) fn syntax() -> Vec<u8> {
    err(b"ERR syntax error")
}
pub(super) fn wrong() -> Vec<u8> {
    err(b"WRONGTYPE Operation against a key holding the wrong kind of value")
}
pub(super) fn unknown_command(args: &[Vec<u8>]) -> Vec<u8> {
    let command = String::from_utf8_lossy(&args[0]);
    let mut prefix = format!(
        "ERR unknown command '{:.128}', with args beginning with: ",
        command
    );
    let mut arg_bytes = Vec::new();
    for arg in args.iter().skip(1) {
        if arg_bytes.len() >= 128 {
            break;
        }
        let text = String::from_utf8_lossy(arg).replace(['\r', '\n'], " ");
        let part = format!("'{:.128}' ", text);
        arg_bytes.extend_from_slice(part.as_bytes());
        arg_bytes.truncate(128);
    }
    prefix.push_str(&String::from_utf8_lossy(&arg_bytes));
    err(prefix.as_bytes())
}
pub(super) fn array(xs: &[Vec<u8>]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", xs.len()).into_bytes();
    for value in xs {
        out.extend(bulk(value));
    }
    out
}
pub(super) fn array_nullable(xs: &[Option<Vec<u8>>]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", xs.len()).into_bytes();
    for value in xs {
        out.extend(value.as_ref().map_or_else(null, |value| bulk(value)));
    }
    out
}
pub(super) fn scan_reply(cursor: u64, keys: &[Vec<u8>]) -> Vec<u8> {
    let mut out = b"*2\r\n".to_vec();
    out.extend(bulk(cursor.to_string().as_bytes()));
    out.extend_from_slice(format!("*{}\r\n", keys.len()).as_bytes());
    for key in keys {
        out.extend(bulk(key));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scan_reply_uses_two_element_resp_array_with_nested_keys() {
        assert_eq!(
            scan_reply(0, &[b"key".to_vec()]),
            b"*2\r\n$1\r\n0\r\n*1\r\n$3\r\nkey\r\n"
        );
    }
}
