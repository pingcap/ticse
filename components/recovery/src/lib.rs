// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::collections::hash_map::Entry;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Mutex;
use dashmap::DashMap;
use http::{Method, Request, Response, StatusCode};
use hyper::Body;

pub static RECOVERY_MODE: AtomicBool = AtomicBool::new(false);
pub static KEYSPACE_WHITE_LIST: DashMap<u32, ()> = DashMap::new();
pub static KEYSPACE_REJECTS: Mutex<KeyspaceRejects> = Mutex::new(KeyspaceRejects::new(10000));

pub fn add_white_list(keyspace: u32) {
    KEYSPACE_WHITE_LIST.insert(keyspace, ());
}

pub fn in_white_list(keyspace: u32) -> bool {
    KEYSPACE_WHITE_LIST.contains_key(&keyspace)
}

pub fn add_rejected_keyspace(keyspace: u32) {
    KEYSPACE_REJECTS.lock().unwrap().add_rejected_keyspace(keyspace);
}

pub fn handle_recovery(req: &Request<Body>, kv: &kvengine::Engine) -> hyper::Result<Response<Body>> {
    let path = req.uri().path();
    match path {
        "/recovery/mode" => {
            Ok(handle_recovery_mode(req))
        },
        "/recovery/rejected" => {
            Ok(handle_recovery_rejected(req, kv))
        },
        "/recovery/white_list" => {
            Ok(handle_recovery_while_list(req))
        },
        _ => Ok(make_response(StatusCode::NOT_FOUND, "Not Found")),
    }
}

fn handle_recovery_mode(req: &Request<Body>) -> Response<Body> {
    match req.method() {
        &Method::GET => {
            let status = RECOVERY_MODE.load(Relaxed).to_string();
            make_response(StatusCode::OK, status)
        },
        &Method::POST => {
            let query = parse_query(req);
            let enable = query.get("enable") == Some("true".into());
            RECOVERY_MODE.store(enable, Relaxed);
            make_response(StatusCode::OK, enable.to_string())
        }
        _ => {
            make_response(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed")
        },
    }
}


fn handle_recovery_rejected(req: &Request<Body>, kv: &kvengine::Engine) -> Response<Body> {
    match req.method() {
        &Method::GET => {
            let mut rejected = KEYSPACE_REJECTS.lock().unwrap().get_rejects();
            // append the keyspaces that has pending compaction to the rejected list.
            let mut all_id_vers = kv.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Some(shard) = kv.get_shard(id_ver.id) {
                    let stats = shard.get_stats();
                    if stats.compaction_score > 1.0 {
                        rejected.push(shard.keyspace_id);
                    }
                }
            }
            rejected.sort();
            rejected.dedup();
            let body_str = serde_json::to_string(&rejected).unwrap();
            make_response(StatusCode::OK, body_str)
        },
        _ => {
            make_response(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed")
        },
    }
}

fn handle_recovery_while_list(req: &Request<Body>) -> Response<Body> {
    match req.method() {
        &Method::GET => {
            let white_list = KEYSPACE_WHITE_LIST.iter().map(|r| *r.key()).collect::<Vec<u32>>();
            let body_str = serde_json::to_string(&white_list).unwrap();
            make_response(StatusCode::OK, body_str)
        },
        &Method::POST => {
            let query = parse_query(req);
            if let Some(keyspace) = get_query_param(&query, "keyspace").and_then(|keyspace| keyspace.parse().ok()) {
                if let Ok(keyspace_id) = keyspace.parse::<u32>() {
                    add_white_list(keyspace_id);
                    make_response(StatusCode::OK, "OK")
                } else {
                    make_response(StatusCode::BAD_REQUEST, "Bad Request")
                }
            } else {
                make_response(StatusCode::BAD_REQUEST, "Bad Request")
            }
        },
        _ => {
            make_response(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed")
        },
    }
}

fn parse_query(req: &Request<Body>) -> HashMap<Cow<str>, Cow<str>> {
    let query = req.uri().query().unwrap_or("");
    url::form_urlencoded::parse(query.as_bytes()).collect()
}

fn get_query_param<'a>(query_pairs: &'a HashMap<Cow<str>, Cow<str>>, key: &str) -> Option<&'a str> {
    query_pairs.get(key).map(|v| v.as_ref())
}

fn make_response<T>(status_code: StatusCode, message: T) -> Response<Body>
where
    T: Into<Body>,
{
    Response::builder()
        .status(status_code)
        .body(message.into())
        .unwrap()
}

struct KeyspaceRejects {
    queue_len: usize,
    queue: VecDeque<u32>,
    map: HashMap<u32, usize>,
}

impl KeyspaceRejects {
    fn new(queue_len: usize) -> Self {
        KeyspaceRejects {
            queue_len,
            queue: VecDeque::new(),
            map: HashMap::new(),
        }
    }

    fn add_rejected_keyspace(&mut self, keyspace: u32) {
        self.queue.push_back(keyspace);
        let count = self.map.entry(keyspace).or_insert(0);
        *count += 1;
        if self.queue.len() >= self.queue_len {
            let front = self.queue.pop_front().unwrap();
            match self.map.entry(front) {
                Entry::Occupied(mut e) => {
                    if *e.get() == 1 {
                        e.remove();
                    } else {
                        *e.get_mut() -= 1;
                    }
                }
                Entry::Vacant(_) => unreachable!(),
            }
        }
    }

    fn get_rejects(&self) -> Vec<u32> {
        self.map.keys().copied().collect()
    }
}
