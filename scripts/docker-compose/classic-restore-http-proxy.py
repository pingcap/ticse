#!/usr/bin/env python3
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
# Modifications Copyright 2026 PingCAP, Inc.
"""Test-only HTTP pass-through with evidence and an explicit response fault.

This proxy never synthesizes a Prepare result. It forwards to the real Worker
(or MinIO), then records the completed upstream response before dropping it.
Run a fresh instance per fault case; every event is appended and fsynced.
"""
import argparse
import hashlib
import http.client
import http.server
import json
import os
import socket
import threading
import time
import urllib.parse


class State:
    def __init__(self, args):
        self.args = args
        self.lock = threading.Lock()
        self.sequence = 0
        self.matched = 0
        self.barrier = threading.Barrier(args.barrier) if args.barrier > 1 else None
        os.makedirs(args.evidence, mode=0o700, exist_ok=False)

    def event(self, event, **fields):
        with self.lock:
            with open(os.path.join(self.args.evidence, 'events.jsonl'), 'a') as output:
                output.write(json.dumps(dict(event=event, time_ns=time.time_ns(), **fields)) + '\n')
                output.flush()
                os.fsync(output.fileno())

    def request_id(self, matched):
        with self.lock:
            self.sequence += 1
            if matched:
                self.matched += 1
            return self.sequence, self.matched if matched else 0


def serve(args):
    os.umask(0o077)
    state = State(args)
    upstream = urllib.parse.urlsplit(args.upstream)
    if upstream.scheme != 'http' or upstream.path not in ('', '/'):
        raise ValueError('upstream must be an HTTP origin')

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def log_message(self, *_):
            pass

        def do_GET(self):
            self.forward()

        def do_HEAD(self):
            self.forward()

        def do_PUT(self):
            self.forward()

        def do_POST(self):
            self.forward()

        def do_DELETE(self):
            self.forward()

        def forward(self):
            path = urllib.parse.urlsplit(self.path).path
            matched = self.command == args.method and path.startswith(args.path_prefix)
            request_id, match_index = state.request_id(matched)
            # Do not persist headers, query strings or request bodies: they can
            # contain source credentials and encryption keys.
            state.event('received', request_id=request_id, method=self.command,
                        path_sha256=hashlib.sha256(path.encode()).hexdigest(),
                        matched=matched, match_index=match_index)
            if matched and match_index <= args.fail_before:
                state.event('fault_hit_503', request_id=request_id)
                self.send_response(503)
                self.send_header('Content-Length', '0')
                self.send_header('Connection', 'close')
                self.end_headers()
                self.close_connection = True
                return
            connection = http.client.HTTPConnection(upstream.hostname, upstream.port, timeout=240)
            try:
                if self.headers.get('Transfer-Encoding'):
                    raise ValueError('chunked requests require a different runner; refusing partial forwarding')
                length = int(self.headers.get('Content-Length', '0'))
                connection.putrequest(self.command, self.path, skip_host=True, skip_accept_encoding=True)
                # Preserve Host for S3 signatures. Host routing is not used by
                # this origin; the TCP connection always goes to --upstream.
                for name, value in self.headers.items():
                    if name.lower() not in ('connection', 'proxy-connection'):
                        connection.putheader(name, value)
                connection.putheader('Connection', 'close')
                connection.endheaders()
                digest = hashlib.sha256()
                prepare_body = bytearray() if path == "/classic-restore/v1/prepare" and length <= 8 * 1024 * 1024 else None
                remaining = length
                while remaining:
                    data = self.rfile.read(min(65536, remaining))
                    if not data:
                        raise EOFError('request body incomplete')
                    remaining -= len(data)
                    digest.update(data)
                    if prepare_body is not None:
                        prepare_body.extend(data)
                    connection.send(data)
                state.event('forwarded', request_id=request_id, request_bytes=length,
                            request_sha256=digest.hexdigest())
                if prepare_body is not None:
                    try:
                        task = json.loads(prepare_body).get('task_spec', {})
                        region_id = task.get('region_id')
                        if isinstance(region_id, int):
                            state.event('prepare_identity', request_id=request_id,
                                        region_id=region_id,
                                        source_count=len(task.get('source_ssts', [])))
                    except (ValueError, TypeError):
                        state.event('prepare_identity_unavailable', request_id=request_id)
                    del prepare_body
                response = connection.getresponse()
                # Prepare replies are bounded by the actual protocol. Other
                # responses are streamed through a spool to avoid unbounded RAM.
                response_path = os.path.join(args.evidence, f'response-{request_id}.bin')
                size = 0
                response_hash = hashlib.sha256()
                with open(response_path, 'xb') as output:
                    while True:
                        data = response.read(65536)
                        if not data:
                            break
                        output.write(data)
                        size += len(data)
                        response_hash.update(data)
                    output.flush()
                    os.fsync(output.fileno())
                state.event('upstream_complete', request_id=request_id,
                            status=response.status, response_bytes=size,
                            response_sha256=response_hash.hexdigest())
                if matched and 200 <= response.status < 300:
                    if args.release_file and match_index == 1:
                        state.event('release_file_wait', request_id=request_id)
                        deadline = time.monotonic() + 120
                        while not os.path.exists(args.release_file):
                            if time.monotonic() >= deadline:
                                raise TimeoutError('test runner did not release completed upstream response')
                            time.sleep(0.05)
                        state.event('release_file_ready', request_id=request_id)
                    if args.barrier > 1 and match_index <= args.barrier:
                        state.event('barrier_arrived', request_id=request_id)
                        state.barrier.wait(timeout=120)
                        state.event('barrier_released', request_id=request_id)
                    if args.drop_success and match_index == 1:
                        state.event('fault_hit_drop_success', request_id=request_id)
                        self.close_connection = True
                        self.connection.shutdown(socket.SHUT_RDWR)
                        return
                self.send_response(response.status)
                for name, value in response.getheaders():
                    if name.lower() not in ('connection', 'transfer-encoding', 'content-length'):
                        self.send_header(name, value)
                self.send_header('Content-Length', response.getheader('Content-Length', str(size)) if self.command == 'HEAD' else str(size))
                self.send_header('Connection', 'close')
                self.end_headers()
                if self.command != 'HEAD':
                    with open(response_path, 'rb') as source:
                        while True:
                            data = source.read(65536)
                            if not data:
                                break
                            self.wfile.write(data)
                self.wfile.flush()
                state.event('downstream_complete', request_id=request_id)
                self.close_connection = True
            except Exception as error:
                # Only the exception type is safe: arbitrary HTTP errors may
                # include credentials or raw source URLs.
                state.event('proxy_error', request_id=request_id, error_type=type(error).__name__)
                self.close_connection = True
            finally:
                connection.close()

    host, port = args.listen.rsplit(':', 1)
    server = http.server.ThreadingHTTPServer((host, int(port)), Handler)
    state.event('ready', listen=args.listen, barrier=args.barrier, drop_success=args.drop_success)
    server.serve_forever()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--listen', required=True)
    parser.add_argument('--upstream', required=True)
    parser.add_argument('--evidence', required=True)
    parser.add_argument('--method', default='POST')
    parser.add_argument('--path-prefix', default='/classic-restore/v1/prepare')
    parser.add_argument('--drop-success', action='store_true')
    parser.add_argument('--fail-before', type=int, default=0, help='return HTTP 503 for this many initial matching requests')
    parser.add_argument('--barrier', type=int, default=1)
    parser.add_argument('--release-file', help='hold the first matching upstream success until this new marker exists')
    arguments = parser.parse_args()
    if arguments.fail_before < 0:
        parser.error('--fail-before must be nonnegative')
    if arguments.barrier < 1:
        parser.error('--barrier must be positive')
    if arguments.release_file and os.path.exists(arguments.release_file):
        parser.error('--release-file must not exist at startup')
    serve(arguments)
