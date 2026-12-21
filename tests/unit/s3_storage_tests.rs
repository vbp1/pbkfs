//! Exercise the real HTTP stack with controlled protocol failures, not a mock store.
use super::*;
use std::{
    io::{BufRead, BufReader},
    net::TcpListener,
    thread,
};

const GOOD:&str="HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 2-3/5\r\nContent-Length: 2\r\nETag: \"abc\"\r\nLast-Modified: Sun, 06 Nov 1994 08:49:37 GMT\r\n\r\nxy";

fn exchange(response: String, requests: usize) -> Result<Vec<u8>> {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let pool = Arc::new(Pool {
        rt: Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?,
        slots: Semaphore::new(2),
        bytes: AtomicU64::new(0),
        requests: AtomicU64::new(0),
    });
    let client = Arc::new(Client::configured("pbs3", pool, |key| match key {
        "AWS_ENDPOINT_URL_S3" => Ok(endpoint.clone()),
        "AWS_REGION" => Ok("us-east-1".into()),
        "AWS_ACCESS_KEY_ID" | "AWS_SECRET_ACCESS_KEY" => Ok("example".into()),
        _ => Err(env::VarError::NotPresent),
    })?);
    let object = Object {
        client,
        key: Key::parse("repo/a")?,
        len: 5,
        etag: "\"abc\"".into(),
    };
    let server = thread::spawn(move || {
        // Accept once, even when the caller performs multiple reads.
        let (socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let mut reader = BufReader::new(socket);
        for _ in 0..requests {
            let mut headers = String::new();
            while !headers.ends_with("\r\n\r\n") {
                assert_ne!(reader.read_line(&mut headers).unwrap(), 0);
            }
            let headers = headers.to_ascii_lowercase();
            assert!(headers.starts_with("get /pbs3/repo/a http/1.1\r\n"));
            assert!(headers.contains("\r\nrange: bytes=2-3\r\n"));
            assert!(headers.contains("\r\nif-match: \"abc\"\r\n"));
            reader.get_mut().write_all(response.as_bytes()).unwrap();
        }
    });
    let result = (0..requests).try_fold(Vec::new(), |mut out, _| -> Result<_> {
        out.extend(object.range(2, 2)?);
        Ok(out)
    });
    server.join().unwrap();
    result
}
#[test]
fn reuse_one_connection() {
    assert_eq!(exchange(GOOD.into(), 2).unwrap(), b"xyxy");
}
#[test]
fn reject_invalid_responses() {
    for (from, to) in [
        ("206", "200"),
        ("206", "404"),
        ("206", "412"),
        ("abc", "def"),
        ("2-3", "1-2"),
        ("/5", "/6"),
        ("xy", "x"),
        ("Length: 2", "Length: 1"),
    ] {
        let err = exchange(GOOD.replace(from, to), 1).unwrap_err();
        println!("rejected {from} -> {to}: {err}");
    }
}
use super::super::validate_s3_root;
use std::ffi::OsStr;
use std::io::Write;
use std::os::unix::ffi::OsStrExt;
#[test]
fn root_preserves_only_unreserved_segments() {
    validate_s3_root(Path::new("s3://bucket-1/a/b.c_D~9")).unwrap();
    for root in [
        "bucket/pg",
        "s3:/bucket/pg",
        "S3://bucket/pg",
        "s3://bucket",
        "s3:///pg",
        "s3://bucket/",
        "s3://bucket/pg/",
        "s3://bucket/pg//full",
        "s3://./pg",
        "s3://bucket/pg/.",
        "s3://bucket/../pg",
        "s3://bucket/%2e%2e/pg",
        "s3://user:pass@bucket/pg",
        "s3://bucket:80/pg",
        "s3://bucket/pg?key",
        "s3://bucket/pg#tag",
        "s3://bucket/pg\\a",
        "s3://bucket/pg a",
        "s3://bucket/база",
        "s3://bucket/pg\nurl=x",
    ] {
        assert!(validate_s3_root(Path::new(root)).is_err(), "{root:?}");
    }
    let raw = OsStr::from_bytes(b"s3://bucket/\xff");
    assert!(validate_s3_root(Path::new(raw)).is_err());
}
#[test]
fn endpoints() {
    for host in [
        "https://s3.us-east-1.amazonaws.com",
        "http://127.0.0.1:9000",
    ] {
        assert!(valid_origin(host));
    }
    for host in [
        "http://example.org",
        "https://user:pass@example.org",
        "http://127.0.0.1/secret",
        "https://foo:0",
    ] {
        assert!(!valid_origin(host));
    }
}
