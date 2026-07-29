// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2021 Datafuse Labs.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Modified by TiKV Project Authors: the CSE fork is loopback/no-TLS only and
// hardens malformed commands, prepared parameters, and pending long data.

// Note to developers: you can find decent overviews of the protocol at
//
//   https://github.com/cwarden/mysql-proxy/blob/master/doc/protocol.rst
//
// and
//
//   https://mariadb.com/kb/en/library/clientserver-protocol/
//
// Wireshark also does a pretty good job at parsing the MySQL protocol.

extern crate mysql_common as myc;

use std::{collections::HashMap, io, io::Write};

use async_trait::async_trait;
use tokio::io::{AsyncRead, AsyncWrite};

pub use crate::myc::constants::{CapabilityFlags, ColumnFlags, ColumnType, StatusFlags};

mod commands;
mod errorcodes;
mod packet_reader;
mod packet_writer;
mod params;
mod resultset;
mod value;
mod writers;

// max payload size 2^(24-1)
pub const U24_MAX: usize = 16_777_215;

/// Meta-information abot a single column, used either to describe a prepared
/// statement parameter or an output column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    /// This column's associated table.
    ///
    /// Note that this is *technically* the table's alias.
    pub table: String,
    /// This column's name.
    ///
    /// Note that this is *technically* the column's alias.
    pub column: String,
    /// This column's type>
    pub coltype: ColumnType,
    /// Any flags associated with this column.
    ///
    /// Of particular interest are `ColumnFlags::UNSIGNED_FLAG` and
    /// `ColumnFlags::NOT_NULL_FLAG`.
    pub colflags: ColumnFlags,
}

/// QueryStatusInfo represents the status of a query.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct OkResponse {
    /// header
    pub header: u8,
    /// affected rows in update/insert
    pub affected_rows: u64,
    /// insert_id in update/insert
    pub last_insert_id: u64,
    /// StatusFlags associated with this query
    pub status_flags: StatusFlags,
    /// Warnings
    pub warnings: u16,
    /// Extra infomation
    pub info: String,
    /// session state change information
    pub session_state_info: String,
}

use crate::{commands::ClientHandshake, packet_reader::PacketReader, packet_writer::PacketWriter};
pub use crate::{
    errorcodes::ErrorKind,
    params::{ParamParser, ParamValue, Params},
    resultset::{InitWriter, QueryResultWriter, RowWriter, StatementMetaWriter},
    value::{ToMysqlValue, Value, ValueInner, decode::to_naive_datetime},
};

const SCRAMBLE_SIZE: usize = 20;
const MYSQL_NATIVE_PASSWORD: &str = "mysql_native_password";

#[async_trait]
/// Implementors of this async-trait can be used to drive a MySQL-compatible
/// database backend.
pub trait AsyncMysqlShim<W: Send> {
    /// The error type produced by operations on this shim.
    ///
    /// Must implement `From<io::Error>` so that transport-level errors can be
    /// lifted.
    type Error: From<io::Error>;

    /// Server version
    fn version(&self) -> String {
        // 5.1.10 because that's what Ruby's ActiveRecord requires
        "5.1.10-alpha-msql-proxy".to_string()
    }

    /// Connection id
    fn connect_id(&self) -> u32 {
        u32::from_le_bytes([0x08, 0x00, 0x00, 0x00])
    }

    /// get auth plugin
    fn default_auth_plugin(&self) -> &str {
        MYSQL_NATIVE_PASSWORD
    }

    /// get auth plugin
    async fn auth_plugin_for_username<'a>(&'a self, _user: &[u8]) -> &'a str {
        MYSQL_NATIVE_PASSWORD
    }

    /// Default salt(scramble) for auth plugin
    fn salt(&self) -> [u8; SCRAMBLE_SIZE] {
        let bs = ";X,po_k}>o6^Wz!/kM}N".as_bytes();
        let mut scramble: [u8; SCRAMBLE_SIZE] = [0; SCRAMBLE_SIZE];
        for i in 0..SCRAMBLE_SIZE {
            scramble[i] = bs[i];
            if scramble[i] == b'\0' || scramble[i] == b'$' {
                scramble[i] += 1;
            }
        }
        scramble
    }

    /// authenticate method for the specified plugin
    async fn authenticate(
        &self,
        _auth_plugin: &str,
        _username: &[u8],
        _salt: &[u8],
        _auth_data: &[u8],
    ) -> bool {
        true
    }

    /// Called when the client issues a request to prepare `query` for later
    /// execution.
    ///
    /// The provided [`StatementMetaWriter`](struct.StatementMetaWriter.html)
    /// should be used to notify the client of the statement id assigned to
    /// the prepared statement, as well as to give metadata about the types
    /// of parameters and returned columns.
    async fn on_prepare<'a>(
        &'a mut self,
        query: &'a str,
        info: StatementMetaWriter<'a, W>,
    ) -> Result<(), Self::Error>;

    /// Called when the client executes a previously prepared statement.
    ///
    /// Any parameters included with the client's command is given in `params`.
    /// A response to the query should be given using the provided
    /// [`QueryResultWriter`](struct.QueryResultWriter.html).
    async fn on_execute<'a>(
        &'a mut self,
        id: u32,
        params: ParamParser<'a>,
        results: QueryResultWriter<'a, W>,
    ) -> Result<(), Self::Error>;

    /// Called when the client wishes to deallocate resources associated with a
    /// previously prepared statement.
    async fn on_close<'a>(&'a mut self, stmt: u32)
    where
        W: 'async_trait;

    /// Called when the client issues a query for immediate execution.
    ///
    /// Results should be returned using the given
    /// [`QueryResultWriter`](struct.QueryResultWriter.html).
    async fn on_query<'a>(
        &'a mut self,
        query: &'a str,
        results: QueryResultWriter<'a, W>,
    ) -> Result<(), Self::Error>;

    /// Called when client switches database.
    async fn on_init<'a>(
        &'a mut self,
        _: &'a str,
        _: InitWriter<'a, W>,
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Called exactly once after the command loop ends so connection-local
    /// transactions and prepared state can be drained before the shim drops.
    async fn on_disconnect(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }
}

/// The options which passed to AsyncMysqlIntermediary struct
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntermediaryOptions {
    /// process use statement on the on_query handler
    pub process_use_statement_on_query: bool,
    /// reject connection if dbname not provided
    pub reject_connection_on_dbname_absence: bool,
    /// Maximum bytes retained across pending `COM_STMT_SEND_LONG_DATA`
    /// packets for one prepared statement.
    pub max_pending_long_data_bytes: usize,
    /// Maximum logical payload bytes retained for one incoming MySQL packet.
    pub max_packet_bytes: usize,
}

impl Default for IntermediaryOptions {
    fn default() -> Self {
        Self {
            process_use_statement_on_query: false,
            reject_connection_on_dbname_absence: false,
            max_pending_long_data_bytes: U24_MAX,
            max_packet_bytes: U24_MAX,
        }
    }
}

#[derive(Default)]
struct StatementData {
    long_data: HashMap<u16, Vec<u8>>,
    long_data_bytes: usize,
    long_data_error: Option<PendingLongDataError>,
    bound_types: Vec<(myc::constants::ColumnType, bool)>,
    params: u16,
}

impl StatementData {
    fn append_long_data(&mut self, parameter: u16, data: &[u8], maximum_bytes: usize) {
        if self.long_data_error.is_some() {
            return;
        }
        if parameter >= self.params {
            self.reject_long_data(PendingLongDataError::InvalidParameter);
            return;
        }
        let retained_bytes = self.long_data_bytes.checked_add(data.len());
        let Some(retained_bytes) = retained_bytes.filter(|retained| *retained <= maximum_bytes)
        else {
            self.reject_long_data(PendingLongDataError::ResourceLimit);
            return;
        };
        self.long_data_bytes = retained_bytes;
        self.long_data.entry(parameter).or_default().extend(data);
    }

    fn reject_long_data(&mut self, error: PendingLongDataError) {
        self.long_data.clear();
        self.long_data_bytes = 0;
        self.long_data_error = Some(error);
    }

    fn reset_long_data(&mut self) {
        self.long_data.clear();
        self.long_data_bytes = 0;
        self.long_data_error = None;
    }
}

#[derive(Clone, Copy)]
enum PendingLongDataError {
    InvalidParameter,
    ResourceLimit,
}

const AUTH_PLUGIN_DATA_PART_1_LENGTH: usize = 8;

/// A server that speaks the MySQL/MariaDB protocol, and can delegate client
/// commands to a backend that implements
/// [`AsyncMysqlShim`](trait.AsyncMysqlShim.html).
pub struct AsyncMysqlIntermediary<B, S: AsyncRead + Unpin, W> {
    pub(crate) client_capabilities: CapabilityFlags,
    process_use_statement_on_query: bool,
    reject_connection_on_dbname_absence: bool,
    max_pending_long_data_bytes: usize,
    shim: B,
    reader: packet_reader::PacketReader<S>,
    writer: packet_writer::PacketWriter<W>,
}

impl<B, R, W> AsyncMysqlIntermediary<B, R, W>
where
    W: AsyncWrite + Send + Unpin,
    B: AsyncMysqlShim<W> + Send + Sync,
    R: AsyncRead + Send + Unpin,
{
    /// Create a new server over two one-way channels and process client
    /// commands until the client disconnects or an error occurs.
    pub async fn run_on(shim: B, stream: R, output_stream: W) -> Result<(), B::Error> {
        Self::run_with_options(shim, stream, output_stream, &Default::default()).await
    }

    /// Create a new server over two one-way channels and process client
    /// commands until the client disconnects or an error occurs, with
    /// config options.
    pub async fn run_with_options(
        mut shim: B,
        input_stream: R,
        mut output_stream: W,
        opts: &IntermediaryOptions,
    ) -> Result<(), B::Error> {
        let process_use_statement_on_query = opts.process_use_statement_on_query;
        let reject_connection_on_dbname_absence = opts.reject_connection_on_dbname_absence;
        let max_pending_long_data_bytes = opts.max_pending_long_data_bytes;
        let max_packet_bytes = opts.max_packet_bytes;
        if max_packet_bytes == 0 || max_packet_bytes > U24_MAX {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid maximum MySQL packet size",
            )
            .into());
        }
        let (_, (handshake, seq, client_capabilities, input_stream)) =
            AsyncMysqlIntermediary::init_before_ssl_with_max_packet_bytes(
                &mut shim,
                input_stream,
                &mut output_stream,
                max_packet_bytes,
            )
            .await?;

        let reader = input_stream;
        let writer = PacketWriter::new(output_stream);

        let mut mi = AsyncMysqlIntermediary {
            client_capabilities,
            process_use_statement_on_query,
            reject_connection_on_dbname_absence,
            max_pending_long_data_bytes,
            shim,
            reader,
            writer,
        };
        mi.init_after_ssl(handshake, seq).await?;
        let run_result = mi.run().await;
        let disconnect_result = mi.shim.on_disconnect().await;
        match run_result {
            Err(error) => Err(error),
            Ok(()) => disconnect_result,
        }
    }

    /// Sends the server handshake and reads a bounded client response.
    pub async fn init_before_ssl(
        shim: &mut B,
        input_stream: R,
        output_stream: &mut W,
    ) -> Result<
        (
            bool,
            (ClientHandshake, u8, CapabilityFlags, PacketReader<R>),
        ),
        B::Error,
    > {
        Self::init_before_ssl_with_max_packet_bytes(shim, input_stream, output_stream, U24_MAX)
            .await
    }

    async fn init_before_ssl_with_max_packet_bytes(
        shim: &mut B,
        input_stream: R,
        output_stream: &mut W,
        max_packet_bytes: usize,
    ) -> Result<
        (
            bool,
            (ClientHandshake, u8, CapabilityFlags, PacketReader<R>),
        ),
        B::Error,
    > {
        let mut reader = PacketReader::with_max_packet_bytes(input_stream, max_packet_bytes);
        let mut writer = PacketWriter::new(output_stream);
        // https://dev.mysql.com/doc/internals/en/connection-phase-packets.html#packet-Protocol::HandshakeV10
        writer.write_all(&[10])?; // protocol 10

        writer.write_all(shim.version().as_bytes())?;
        writer.write_all(&[0x00])?;

        // connection_id (4 bytes)
        writer.write_all(&shim.connect_id().to_le_bytes())?;

        let server_capabilities = CapabilityFlags::CLIENT_PROTOCOL_41
            | CapabilityFlags::CLIENT_SECURE_CONNECTION
            | CapabilityFlags::CLIENT_PLUGIN_AUTH
            | CapabilityFlags::CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
            | CapabilityFlags::CLIENT_CONNECT_WITH_DB
            | CapabilityFlags::CLIENT_DEPRECATE_EOF;

        let server_capabilities_vec = server_capabilities.bits().to_le_bytes();
        let default_auth_plugin = shim.default_auth_plugin();
        let scramble = shim.salt();

        writer.write_all(&scramble[0..AUTH_PLUGIN_DATA_PART_1_LENGTH])?; // auth-plugin-data-part-1
        writer.write_all(&[0x00])?;

        writer.write_all(&server_capabilities_vec[..2])?; // The lower 2 bytes of the Capabilities Flags, 0x42
        // self.writer.write_all(&[0x00, 0x42])?;
        writer.write_all(&[0x21])?; // UTF8_GENERAL_CI
        writer.write_all(&[0x00, 0x00])?; // status_flags
        writer.write_all(&server_capabilities_vec[2..4])?; // The upper 2 bytes of the Capabilities Flags

        if default_auth_plugin.is_empty() {
            // no plugins
            writer.write_all(&[0x00])?;
        } else {
            writer.write_all(&((scramble.len() + 1) as u8).to_le_bytes())?; // length of the combined auth_plugin_data(scramble), if auth_plugin_data_len is > 0
        }
        writer.write_all(&[0x00; 10][..])?; // 10 bytes filler

        // Part2 of the auth_plugin_data
        // $len=MAX(13, length of auth-plugin-data - 8)
        writer.write_all(&scramble[AUTH_PLUGIN_DATA_PART_1_LENGTH..])?; // 12 bytes
        writer.write_all(&[0x00])?;

        // Plugin name
        writer.write_all(default_auth_plugin.as_bytes())?;
        writer.write_all(&[0x00])?;
        writer.end_packet().await?;
        writer.flush_all().await?;

        let (seq, handshake) = reader.next_async().await?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "peer terminated connection",
            )
        })?;

        let handshake = commands::client_handshake(&handshake, false)
            .map_err(redacted_handshake_error)?
            .1;

        writer.set_seq(seq.wrapping_add(1));

        if handshake.capabilities.contains(CapabilityFlags::CLIENT_SSL) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "client requested SSL despite us not advertising support for it",
            )
            .into());
        }

        Ok((false, (handshake, seq, server_capabilities, reader)))
    }

    pub async fn init_after_ssl(
        &mut self,
        handshake: ClientHandshake,
        mut seq: u8,
    ) -> Result<(), B::Error> {
        let scramble = self.shim.salt();
        {
            if !handshake
                .capabilities
                .contains(CapabilityFlags::CLIENT_PROTOCOL_41)
            {
                let err = io::Error::new(
                    io::ErrorKind::ConnectionAborted,
                    "Required capability: CLIENT_PROTOCOL_41, please upgrade your MySQL client version",
                );
                return Err(err.into());
            }

            self.client_capabilities = handshake.capabilities;
            let mut auth_response = handshake.auth_response.clone();
            if let Some(username) = &handshake.username {
                let auth_plugin_expect = self.shim.auth_plugin_for_username(username).await;

                // auth switch
                if !auth_plugin_expect.is_empty()
                    && auth_response.is_empty()
                    && handshake.auth_plugin != auth_plugin_expect.as_bytes()
                {
                    self.writer.set_seq(seq.wrapping_add(1));
                    self.writer.write_all(&[0xfe])?;
                    self.writer.write_all(auth_plugin_expect.as_bytes())?;
                    self.writer.write_all(&[0x00])?;
                    self.writer.write_all(&scramble)?;
                    self.writer.write_all(&[0x00])?;

                    self.writer.end_packet().await?;
                    self.writer.flush_all().await?;

                    {
                        let (rseq, auth_response_data) =
                            self.reader.next_async().await?.ok_or_else(|| {
                                io::Error::new(
                                    io::ErrorKind::ConnectionAborted,
                                    "peer terminated connection",
                                )
                            })?;

                        seq = rseq;
                        auth_response = auth_response_data.to_vec();
                    }
                }

                self.writer.set_seq(seq.wrapping_add(1));

                if !self
                    .shim
                    .authenticate(
                        auth_plugin_expect,
                        username,
                        &scramble,
                        auth_response.as_slice(),
                    )
                    .await
                {
                    let err_msg = "authentication failed";
                    writers::write_err(
                        ErrorKind::ER_ACCESS_DENIED_NO_PASSWORD_ERROR,
                        err_msg.as_bytes(),
                        &mut self.writer,
                    )
                    .await?;
                    self.writer.flush_all().await?;
                    return Err(io::Error::new(io::ErrorKind::PermissionDenied, err_msg).into());
                }

                if let Some(Ok(db)) = handshake.db.as_ref().map(|x| std::str::from_utf8(x)) {
                    let w = InitWriter {
                        client_capabilities: self.client_capabilities,
                        writer: &mut self.writer,
                    };
                    self.shim.on_init(db, w).await?;
                } else if self.reject_connection_on_dbname_absence {
                    writers::write_err(
                        ErrorKind::ER_DATABASE_NAME,
                        "database required on connection".as_bytes(),
                        &mut self.writer,
                    )
                    .await?;
                } else {
                    writers::write_ok_packet(
                        &mut self.writer,
                        self.client_capabilities,
                        OkResponse::default(),
                    )
                    .await?;
                }
            }

            self.writer.flush_all().await?;
        };

        Ok(())
    }

    async fn run(&mut self) -> Result<(), B::Error> {
        use crate::commands::Command;

        let mut stmts: HashMap<u32, _> = HashMap::new();
        while let Some((seq, packet)) = self.reader.next_async().await? {
            self.writer.set_seq(seq.wrapping_add(1));
            let res = commands::parse(&packet);
            match res {
                Ok(cmd) => {
                    match cmd.1 {
                        Command::Query(q) => {
                            if !self.process_use_statement_on_query
                                && (q.starts_with(b"USE ") || q.starts_with(b"use "))
                            {
                                let w = InitWriter {
                                    client_capabilities: self.client_capabilities,
                                    writer: &mut self.writer,
                                };
                                let schema = ::std::str::from_utf8(&q[b"USE ".len()..])
                                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                                let schema = schema.trim().trim_end_matches(';').trim_matches('`');
                                self.shim.on_init(schema, w).await?;
                            } else {
                                let w = QueryResultWriter::new(
                                    &mut self.writer,
                                    false,
                                    self.client_capabilities,
                                );
                                self.shim
                                    .on_query(
                                        ::std::str::from_utf8(q).map_err(|e| {
                                            io::Error::new(io::ErrorKind::InvalidData, e)
                                        })?,
                                        w,
                                    )
                                    .await?;
                            }
                        }
                        Command::Prepare(q) => {
                            let w = StatementMetaWriter {
                                writer: &mut self.writer,
                                stmts: &mut stmts,
                                client_capabilities: self.client_capabilities,
                            };

                            self.shim
                                .on_prepare(
                                    ::std::str::from_utf8(q).map_err(|e| {
                                        io::Error::new(io::ErrorKind::InvalidData, e)
                                    })?,
                                    w,
                                )
                                .await?;
                        }
                        Command::Execute { stmt, params } => {
                            let state = stmts.get_mut(&stmt).ok_or_else(|| {
                                io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "asked to execute an unknown statement",
                                )
                            })?;
                            {
                                let params = params::ParamParser::new(params, state);
                                let w = QueryResultWriter::new(
                                    &mut self.writer,
                                    true,
                                    self.client_capabilities,
                                );
                                self.shim.on_execute(stmt, params, w).await?;
                            }
                            state.reset_long_data();
                        }
                        Command::SendLongData { stmt, param, data } => {
                            let state = stmts.get_mut(&stmt).ok_or_else(|| {
                                io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "got long data for an unknown statement",
                                )
                            })?;
                            state.append_long_data(param, data, self.max_pending_long_data_bytes);
                        }
                        Command::Close(stmt) => {
                            self.shim.on_close(stmt).await;
                            stmts.remove(&stmt);
                            // NOTE: spec dictates no response from server
                        }
                        Command::ListFields(_) => {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "unsupported MySQL command",
                            )
                            .into());
                        }
                        Command::Init(schema) => {
                            let w = InitWriter {
                                client_capabilities: self.client_capabilities,
                                writer: &mut self.writer,
                            };
                            self.shim
                                .on_init(
                                    ::std::str::from_utf8(schema).map_err(|e| {
                                        io::Error::new(io::ErrorKind::InvalidData, e)
                                    })?,
                                    w,
                                )
                                .await?;
                        }
                        Command::Ping => {
                            writers::write_ok_packet(
                                &mut self.writer,
                                self.client_capabilities,
                                OkResponse::default(),
                            )
                            .await?;
                        }
                        Command::Quit => {
                            break;
                        }
                    }
                    self.writer.flush_all().await?;
                }
                Err(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid or unsupported MySQL command",
                    )
                    .into());
                }
            }
        }
        Ok(())
    }
}

fn redacted_handshake_error(error: nom::Err<nom::error::Error<&[u8]>>) -> io::Error {
    match error {
        nom::Err::Incomplete(_) => io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "client sent incomplete handshake",
        ),
        nom::Err::Failure(error) | nom::Err::Error(error)
            if error.code == nom::error::ErrorKind::Eof =>
        {
            io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "client did not complete handshake",
            )
        }
        nom::Err::Failure(_) | nom::Err::Error(_) => {
            io::Error::new(io::ErrorKind::InvalidData, "bad client handshake")
        }
    }
}

#[cfg(test)]
mod cse_tests {
    use super::*;

    #[test]
    fn pending_long_data_is_bounded_across_chunks() {
        let mut statement = StatementData {
            params: 1,
            ..StatementData::default()
        };
        statement.append_long_data(0, b"abc", 6);
        statement.append_long_data(0, b"def", 6);
        assert_eq!(statement.long_data_bytes, 6);
        assert_eq!(statement.long_data.get(&0).unwrap(), b"abcdef");

        statement.append_long_data(0, b"g", 6);
        assert_eq!(statement.long_data_bytes, 0);
        assert!(statement.long_data.is_empty());
        assert!(matches!(
            statement.long_data_error,
            Some(PendingLongDataError::ResourceLimit)
        ));

        statement.reset_long_data();
        assert!(statement.long_data_error.is_none());
    }

    #[test]
    fn pending_long_data_rejects_unknown_parameter_without_retaining_bytes() {
        let mut statement = StatementData {
            params: 1,
            ..StatementData::default()
        };
        statement.append_long_data(1, b"value", 1024);
        assert_eq!(statement.long_data_bytes, 0);
        assert!(statement.long_data.is_empty());
        assert!(matches!(
            statement.long_data_error,
            Some(PendingLongDataError::InvalidParameter)
        ));
    }

    #[test]
    fn malformed_handshake_errors_do_not_retain_input() {
        let sensitive = b"username-and-auth-response";
        for code in [nom::error::ErrorKind::Eof, nom::error::ErrorKind::Tag] {
            let error = redacted_handshake_error(nom::Err::Error(nom::error::Error::new(
                sensitive.as_slice(),
                code,
            )));
            assert!(!error.to_string().contains("username-and-auth-response"));
            assert!(!format!("{error:?}").contains("username-and-auth-response"));
        }
    }

    #[test]
    fn packet_limit_is_explicit_and_bounded_by_default() {
        let options = IntermediaryOptions::default();
        assert_eq!(options.max_packet_bytes, U24_MAX);
        assert_eq!(options.max_pending_long_data_bytes, U24_MAX);
    }
}
