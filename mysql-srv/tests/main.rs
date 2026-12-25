extern crate chrono;
extern crate mysql_async as mysql;
extern crate mysql_common as myc;
extern crate mysql_srv;
extern crate tokio;

use core::iter;
use std::collections::HashMap;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use std::{io, net};

use database_utils::TlsMode;
use futures::StreamExt;
use mysql::consts::Command;
use mysql::prelude::Queryable;
use mysql::{Row, ServerError};
use mysql_srv::{
    AuthCache, AuthKeys, AuthPlugin, CachedSchema, CachingSha2Password, Column,
    DEFAULT_CONNECT_TIMEOUT, ErrorKind, MySqlIntermediary, MySqlShim, ParamParser,
    QueryResultWriter, QueryResultsResponse, StatementMetaWriter, UserPasswords,
};
use readyset_adapter_types::DeallocateId;
use readyset_data::encoding::{Encoding, SingleByteCharset};
use readyset_tls::{ServerCertVerification, TlsAcceptor, get_tls_client_config};
use readyset_util::redacted::RedactedString;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::pki_types::ServerName;

static DEFAULT_CHARACTER_SET: u16 = myc::constants::UTF8_GENERAL_CI;

const TEST_USER: &str = "user";
const TEST_PASSWORD: &str = "password";
/// Above u32::MAX, to check the handshake carries only the low 32 bits.
const TEST_CONNECTION_ID: u64 = (1 << 32) + 42;

struct TestingShim<Q, P, E, I, CU, W> {
    columns: Vec<Column>,
    params: Vec<Column>,
    on_q: Q,
    on_p: P,
    on_e: E,
    on_i: I,
    on_cu: CU,
    #[allow(clippy::type_complexity)]
    password_fn: Option<Box<dyn Fn(&str) -> Option<Vec<u8>> + Send>>,
    #[allow(clippy::type_complexity)]
    charset_fn: Option<Box<dyn FnMut(u16) -> io::Result<()> + Send>>,
    client_encoding: Encoding,
    _phantom: PhantomData<W>,
}

impl<Q, P, E, I, CU, W> MySqlShim<W> for TestingShim<Q, P, E, I, CU, W>
where
    Q: for<'a> FnMut(
            &'a str,
            QueryResultWriter<'a, W>,
        ) -> Pin<Box<dyn Future<Output = io::Result<()>> + 'a + Send>>
        + Send,
    P: FnMut(&str) -> u32 + Send,
    E: for<'a> FnMut(
            u32,
            Vec<mysql_srv::ParamValue>,
            QueryResultWriter<'a, W>,
        ) -> Pin<Box<dyn Future<Output = io::Result<()>> + 'a + Send>>
        + Send,
    I: for<'a> FnMut(&'a str) -> Pin<Box<dyn Future<Output = io::Result<()>> + 'a + Send>> + Send,
    CU: for<'a> FnMut(
            &'a str,
            &'a str,
            &'a str,
        ) -> Pin<Box<dyn Future<Output = io::Result<()>> + 'a + Send>>
        + Send,
    W: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    async fn on_prepare(
        &mut self,
        query: &str,
        info: StatementMetaWriter<'_, W>,
        _schema_cache: &mut HashMap<u32, CachedSchema>,
    ) -> io::Result<()> {
        let id = (self.on_p)(query);
        info.reply(id, &self.params, &self.columns).await
    }

    async fn set_auth_info(
        &mut self,
        _user: &str,
        _password: Option<RedactedString>,
        _interactive: bool,
    ) -> io::Result<()> {
        Ok(())
    }

    async fn set_charset(&mut self, charset: u16) -> io::Result<()> {
        match &mut self.charset_fn {
            Some(f) => f(charset),
            None => Ok(()),
        }
    }

    async fn on_execute(
        &mut self,
        id: u32,
        params: ParamParser<'_>,
        results: QueryResultWriter<'_, W>,
        _schema_cache: &mut HashMap<u32, CachedSchema>,
    ) -> io::Result<()> {
        let mut extract_params = Vec::new();
        for p in params {
            extract_params.push(p.map_err(|e| {
                let e: std::io::Error = e.into();
                e
            })?);
        }
        (self.on_e)(id, extract_params, results).await
    }

    async fn on_close(&mut self, _: DeallocateId) {}

    async fn on_ping(&mut self) -> io::Result<()> {
        Ok(())
    }

    async fn on_reset(&mut self) -> io::Result<()> {
        Ok(())
    }

    async fn on_init(&mut self, schema: &str) -> io::Result<()> {
        (self.on_i)(schema).await
    }

    async fn on_change_user(
        &mut self,
        username: &str,
        password: &str,
        schema: &str,
    ) -> io::Result<()> {
        (self.on_cu)(username, password, schema).await
    }
    async fn on_query(
        &mut self,
        query: &str,
        results: QueryResultWriter<'_, W>,
    ) -> QueryResultsResponse {
        // The test client probes server variables at connection setup. Under a client encoding
        // that remaps ASCII (e.g. swe7) the '@' bytes decode to other chars, so as a bit of a
        // hack, also detect the probe by a variable name that survives the mangling.
        if query.starts_with("SELECT @@")
            || query.starts_with("select @@")
            || query.contains("max_allowed_packet")
        {
            let var = &query.get(b"SELECT @@".len()..);
            match var {
                Some("max_allowed_packet") => {
                    let cols = &[Column {
                        schema: String::new(),
                        table: String::new(),
                        org_table: String::new(),
                        column: "@@max_allowed_packet".to_owned(),
                        org_name: String::new(),
                        coltype: myc::constants::ColumnType::MYSQL_TYPE_LONG,
                        column_length: 11,
                        colflags: myc::constants::ColumnFlags::UNSIGNED_FLAG,
                        character_set: DEFAULT_CHARACTER_SET,
                        decimals: 0,
                    }];
                    let mut w = results.start(cols).await.expect("cols");
                    w.write_row(iter::once(67108864u32)).await.expect("writer");
                    QueryResultsResponse::IoResult(w.finish().await)
                }
                _ => QueryResultsResponse::IoResult(results.completed(0, 0, None, 0, &[]).await),
            }
        } else {
            QueryResultsResponse::IoResult((self.on_q)(query, results).await)
        }
    }

    fn password_for_username(&self, username: &str) -> Option<UserPasswords> {
        if let Some(f) = &self.password_fn {
            return f(username).map(UserPasswords::new);
        }
        if username == TEST_USER {
            Some(UserPasswords::new(TEST_PASSWORD.as_bytes().to_vec()))
        } else {
            None
        }
    }

    fn version(&self) -> String {
        "8.0.26-readyset\0".to_string()
    }

    fn connection_id(&self) -> u64 {
        TEST_CONNECTION_ID
    }

    fn client_encoding(&self) -> Encoding {
        self.client_encoding
    }
}

impl<Q, P, E, I, CU> TestingShim<Q, P, E, I, CU, TcpStream>
where
    Q: for<'a> FnMut(
            &'a str,
            QueryResultWriter<'a, TcpStream>,
        ) -> Pin<Box<dyn Future<Output = io::Result<()>> + 'a + Send>>
        + Send
        + 'static,
    P: FnMut(&str) -> u32 + Send + 'static,
    E: for<'a> FnMut(
            u32,
            Vec<mysql_srv::ParamValue>,
            QueryResultWriter<'a, TcpStream>,
        ) -> Pin<Box<dyn Future<Output = io::Result<()>> + 'a + Send>>
        + Send
        + 'static,
    I: for<'a> FnMut(&'a str) -> Pin<Box<dyn Future<Output = io::Result<()>> + 'a + Send>>
        + Send
        + 'static,
    CU: for<'a> FnMut(
            &'a str,
            &'a str,
            &'a str,
        ) -> Pin<Box<dyn Future<Output = io::Result<()>> + 'a + Send>>
        + Send
        + 'static,
{
    fn new(on_q: Q, on_p: P, on_e: E, on_i: I, on_cu: CU) -> Self {
        TestingShim {
            columns: Vec::new(),
            params: Vec::new(),
            on_q,
            on_p,
            on_e,
            on_i,
            on_cu,
            password_fn: None,
            charset_fn: None,
            client_encoding: Encoding::Utf8,
            _phantom: PhantomData,
        }
    }

    fn with_client_encoding(mut self, encoding: Encoding) -> Self {
        self.client_encoding = encoding;
        self
    }

    fn with_params(mut self, p: Vec<Column>) -> Self {
        self.params = p;
        self
    }

    fn with_columns(mut self, c: Vec<Column>) -> Self {
        self.columns = c;
        self
    }

    fn with_password_fn(mut self, f: impl Fn(&str) -> Option<Vec<u8>> + Send + 'static) -> Self {
        self.password_fn = Some(Box::new(f));
        self
    }

    fn with_charset_fn(mut self, f: impl FnMut(u16) -> io::Result<()> + Send + 'static) -> Self {
        self.charset_fn = Some(Box::new(f));
        self
    }

    async fn test<C>(self, c: C)
    where
        C: for<'a> FnOnce(&'a mut mysql::Conn) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>,
    {
        self.test_with_opts(c, "").await;
    }

    async fn test_with_opts<C>(self, c: C, extra_opts: &str)
    where
        C: for<'a> FnOnce(&'a mut mysql::Conn) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>,
    {
        self.test_with_opts_server_result(c, extra_opts)
            .await
            .unwrap();
    }

    /// Like [`TestingShim::test_with_opts`], but returns the server's result instead of
    /// unwrapping it, for tests that expect the server to tear down the connection.
    async fn test_with_opts_server_result<C>(self, c: C, extra_opts: &str) -> io::Result<()>
    where
        C: for<'a> FnOnce(&'a mut mysql::Conn) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>,
    {
        let (port, server_handle) = self.spawn_server();

        // Connect to the server
        let mut url = format!("mysql://{TEST_USER}:{TEST_PASSWORD}@127.0.0.1:{port}");
        if !extra_opts.is_empty() {
            url.push('?');
            url.push_str(extra_opts);
        }
        let mut db = mysql::Conn::new(mysql::Opts::from_url(&url).unwrap())
            .await
            .unwrap();

        // Run the test closure
        c(&mut db).await;

        // Clean up
        drop(db);
        server_handle.await.unwrap()
    }

    /// Serve a single connection on an ephemeral port and return the port along with the
    /// server task.
    fn spawn_server(self) -> (u16, tokio::task::JoinHandle<io::Result<()>>) {
        let _ = AuthKeys::initialize(None);
        let listener = net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        // Convert to async TcpListener
        let listener = {
            listener
                .set_nonblocking(true)
                .expect("couldn't set nonblocking");
            TcpListener::from_std(listener).unwrap()
        };

        // Pre-populate the auth cache with the default test user so that
        // every caching_sha2_password client hits fast-auth without needing
        // the RSA full-auth exchange (gated off by default).
        let auth_cache = AuthCache::new();
        auth_cache.insert(
            TEST_USER,
            &UserPasswords::new(TEST_PASSWORD.as_bytes().to_vec()),
        );

        // Spawn the server task
        let server_handle = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            MySqlIntermediary::run_on_tcp(
                self,
                socket,
                false,
                None,
                TlsMode::Optional,
                auth_cache,
                AuthPlugin::default(),
                DEFAULT_CONNECT_TIMEOUT,
            )
            .await
        });
        (port, server_handle)
    }
}

#[tokio::test]
async fn it_connects() {
    TestingShim::new(
        move |_, _| unreachable!(),
        move |_| unreachable!(),
        move |_, _, _| unreachable!(),
        move |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .test(|_| Box::pin(async move {}))
    .await;
}

#[tokio::test]
async fn handshake_sends_low_32_bits_of_connection_id() {
    TestingShim::new(
        move |_, _| unreachable!(),
        move |_| unreachable!(),
        move |_, _, _| unreachable!(),
        move |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .test(|conn| {
        Box::pin(async move {
            assert_eq!(conn.id(), TEST_CONNECTION_ID as u32);
        })
    })
    .await;
}

/*
#[test]
fn failed_authentication() {
    let shim = TestingShim::new(
        |_, _| unreachable!(),
        |_| unreachable!(),
        |_, _, _| unreachable!(),
        |_| unreachable!(),
    );
    let listener = net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let jh = thread::spawn(move || {
        let (s, _) = listener.accept().unwrap();
        MySqlIntermediary::run_on_tcp(shim, s, false)
    });

    let res = mysql::Conn::new(&format!("mysql://user:bad_password@127.0.0.1:{}", port));
    assert!(res.is_err());
    match res.err().unwrap() {
        mysql::Error::MySqlError(err) => {
            assert_eq!(err.code, u16::from(ErrorKind::ER_ACCESS_DENIED_ERROR));
            assert_eq!(err.message, "Access denied for user user".to_owned());
        }
        err => panic!("Not a mysql error: {:?}", err),
    }

    jh.join().unwrap().unwrap();
}
 */
#[tokio::test]
async fn it_inits_ok() {
    TestingShim::new(
        |_, _| unreachable!(),
        |_| unreachable!(),
        |_, _, _| unreachable!(),
        |schema| {
            assert_eq!(schema, "test");
            Box::pin(async move { Ok(()) })
        },
        |_, _, _| unreachable!(),
    )
    .test(|db| {
        Box::pin(async move {
            db.write_command_data(Command::COM_INIT_DB, "test")
                .await
                .unwrap();
            let packet = db.read_packet().await.unwrap();
            // OK packet: [0x00, affected_rows(0), last_insert_id(0), status_flags(2), warnings(2)]
            assert_eq!(packet[0], 0x00, "expected OK packet");
            let status_flags =
                myc::constants::StatusFlags::from_bits_truncate(u16::from_le_bytes([
                    packet[3], packet[4],
                ]));
            assert!(
                status_flags.contains(myc::constants::StatusFlags::SERVER_STATUS_AUTOCOMMIT),
                "COM_INIT_DB OK should include SERVER_STATUS_AUTOCOMMIT, got {status_flags:?}"
            );
        })
    })
    .await;
}

#[tokio::test]
async fn it_inits_error() {
    TestingShim::new(
        |_, _| unreachable!(),
        |_| unreachable!(),
        |_, _, _| unreachable!(),
        |schema| {
            assert_eq!(schema, "test");
            Box::pin(async move { Err(io::Error::other(format!("Database {schema} not found"))) })
        },
        |_, _, _| unreachable!(),
    )
    .test(|db| {
        Box::pin(async move {
            db.write_command_data(Command::COM_INIT_DB, "test")
                .await
                .unwrap();
            let res = db.read_packet().await;
            assert!(res.is_err());
        })
    })
    .await;
}

/// When the shim rejects the handshake database, the client receives ER_BAD_DB_ERROR and the
/// server closes the connection cleanly.
#[tokio::test]
async fn handshake_db_error_returns_bad_db_error() {
    let (port, server_handle) = TestingShim::new(
        |_, _| unreachable!(),
        |_| unreachable!(),
        |_, _, _| unreachable!(),
        |schema| {
            assert_eq!(schema, "test");
            Box::pin(async move { Err(io::Error::other(format!("Unknown database '{schema}'"))) })
        },
        |_, _, _| unreachable!(),
    )
    .spawn_server();

    let url = format!("mysql://{TEST_USER}:{TEST_PASSWORD}@127.0.0.1:{port}/test");
    let err = mysql::Conn::new(mysql::Opts::from_url(&url).unwrap())
        .await
        .unwrap_err();
    let mysql::Error::Server(err) = err else {
        panic!("expected server error, got {err:?}");
    };
    assert_eq!(err.code, u16::from(ErrorKind::ER_BAD_DB_ERROR));
    assert_eq!(err.message, "Unknown database 'test'");
    server_handle.await.unwrap().unwrap();
}

/// When the shim rejects the handshake charset, the client receives ER_HANDSHAKE_ERROR and the
/// server closes the connection cleanly.
#[tokio::test]
async fn handshake_charset_error_returns_handshake_error() {
    let (port, server_handle) = TestingShim::new(
        |_, _| unreachable!(),
        |_| unreachable!(),
        |_, _, _| unreachable!(),
        |_| unreachable!(),
        |_, _, _| unreachable!(),
    )
    .with_charset_fn(|_| Err(io::Error::other("upstream went away")))
    .spawn_server();

    let url = format!("mysql://{TEST_USER}:{TEST_PASSWORD}@127.0.0.1:{port}");
    let err = mysql::Conn::new(mysql::Opts::from_url(&url).unwrap())
        .await
        .unwrap_err();
    let mysql::Error::Server(err) = err else {
        panic!("expected server error, got {err:?}");
    };
    assert_eq!(err.code, u16::from(ErrorKind::ER_HANDSHAKE_ERROR));
    assert_eq!(err.message, "upstream went away");
    server_handle.await.unwrap().unwrap();
}

/// When the shim rejects the COM_CHANGE_USER charset, the server closes the connection.
#[tokio::test]
async fn change_user_charset_error_closes_connection() {
    let mut calls = 0;
    let err = TestingShim::new(
        |_, w| Box::pin(async move { w.completed(0, 0, None, 0, &[]).await }),
        |_| unreachable!(),
        |_, _, _| unreachable!(),
        |_| unreachable!(),
        |_, _, _| Box::pin(async { Ok(()) }),
    )
    .with_charset_fn(move |_| {
        calls += 1;
        if calls == 1 {
            Ok(())
        } else {
            Err(io::Error::other("upstream went away"))
        }
    })
    .test_with_opts_server_result(
        |db| {
            Box::pin(async move {
                let opts = mysql::ChangeUserOpts::new()
                    .with_user(Some(TEST_USER.into()))
                    .with_pass(Some(TEST_PASSWORD.into()));
                let err = db.change_user(opts).await.unwrap_err();
                assert!(matches!(err, mysql::Error::Io(_)), "{err:?}");
            })
        },
        "",
    )
    .await
    .unwrap_err();
    assert_eq!(err.to_string(), "upstream went away");
}

/// Pick a byte whose decoded char is non-ASCII and encodes back to the same byte, proving a
/// transcoding pass happened for this charset. Charsets whose decoded chars are all ASCII
/// (ascii itself) have no such byte.
fn non_ascii_roundtrip_probe(charset: SingleByteCharset) -> Option<char> {
    let encoding = Encoding::SingleByte(charset);
    (0u8..=255).find_map(|b| {
        let s = encoding.decode(&[b]).unwrap();
        let c = s.chars().next().unwrap();
        (!c.is_ascii() && *encoding.encode(&s).unwrap() == [b]).then_some(c)
    })
}

#[tokio::test]
async fn single_byte_query_is_decoded() {
    for &charset in SingleByteCharset::ALL {
        let encoding = Encoding::SingleByte(charset);
        let Some(probe) = non_ascii_roundtrip_probe(charset) else {
            continue;
        };
        let expected = format!("SELECT '{probe}'");
        let wire = encoding.encode(&expected).unwrap().into_owned();
        let expected_query = expected.clone();
        TestingShim::new(
            move |query, w| {
                assert_eq!(query, expected_query);
                Box::pin(async move { w.completed(0, 0, None, 0, &[]).await })
            },
            |_| unreachable!(),
            |_, _, _| unreachable!(),
            |_| unreachable!(),
            |_, _, _| unreachable!(),
        )
        .with_client_encoding(encoding)
        .test(move |db| {
            Box::pin(async move {
                db.write_command_data(Command::COM_QUERY, &wire)
                    .await
                    .unwrap();
                let packet = db.read_packet().await.unwrap();
                assert_eq!(packet[0], 0x00, "expected OK packet for {encoding}");
            })
        })
        .await;
    }
}

/// Assert that a client-side read error is an ER_INVALID_CHARACTER_STRING (1300) ERR packet.
fn assert_invalid_character_string(err: mysql::Error) {
    let mysql::Error::Server(err) = err else {
        panic!("expected server error: {err:?}");
    };
    assert_eq!(err.code, 1300);
    assert!(
        err.message.starts_with("Invalid character string: '"),
        "unexpected message: {}",
        err.message
    );
}

#[tokio::test]
async fn invalid_utf8_query_statement_errors() {
    TestingShim::new(
        |query, w| {
            assert_eq!(query, "SELECT 1");
            Box::pin(async move { w.completed(0, 0, None, 0, &[]).await })
        },
        |_| unreachable!(),
        |_, _, _| unreachable!(),
        |_| unreachable!(),
        |_, _, _| unreachable!(),
    )
    .test(|db| {
        Box::pin(async move {
            db.write_command_data(Command::COM_QUERY, b"SELECT 'N\xE3o'")
                .await
                .unwrap();
            let err = db.read_packet().await.unwrap_err();
            assert_invalid_character_string(err);
            // The connection survives the rejected statement.
            db.write_command_data(Command::COM_QUERY, b"SELECT 1")
                .await
                .unwrap();
            let packet = db.read_packet().await.unwrap();
            assert_eq!(packet[0], 0x00, "expected OK packet: {packet:?}");
        })
    })
    .await;
}

#[tokio::test]
async fn invalid_utf8_prepare_statement_errors() {
    TestingShim::new(
        |query, w| {
            assert_eq!(query, "SELECT 1");
            Box::pin(async move { w.completed(0, 0, None, 0, &[]).await })
        },
        |_| unreachable!(),
        |_, _, _| unreachable!(),
        |_| unreachable!(),
        |_, _, _| unreachable!(),
    )
    .test(|db| {
        Box::pin(async move {
            db.write_command_data(Command::COM_STMT_PREPARE, b"SELECT 'N\xE3o'")
                .await
                .unwrap();
            let err = db.read_packet().await.unwrap_err();
            assert_invalid_character_string(err);
            db.write_command_data(Command::COM_QUERY, b"SELECT 1")
                .await
                .unwrap();
            let packet = db.read_packet().await.unwrap();
            assert_eq!(packet[0], 0x00, "expected OK packet: {packet:?}");
        })
    })
    .await;
}

#[tokio::test]
async fn invalid_utf8_init_statement_errors() {
    TestingShim::new(
        |query, w| {
            assert_eq!(query, "SELECT 1");
            Box::pin(async move { w.completed(0, 0, None, 0, &[]).await })
        },
        |_| unreachable!(),
        |_, _, _| unreachable!(),
        |_| unreachable!(),
        |_, _, _| unreachable!(),
    )
    .test(|db| {
        Box::pin(async move {
            db.write_command_data(Command::COM_INIT_DB, b"caf\xE9")
                .await
                .unwrap();
            let err = db.read_packet().await.unwrap_err();
            assert_invalid_character_string(err);
            db.write_command_data(Command::COM_QUERY, b"SELECT 1")
                .await
                .unwrap();
            let packet = db.read_packet().await.unwrap();
            assert_eq!(packet[0], 0x00, "expected OK packet: {packet:?}");
        })
    })
    .await;
}

#[tokio::test]
async fn single_byte_prepare_is_decoded() {
    for &charset in SingleByteCharset::ALL {
        let encoding = Encoding::SingleByte(charset);
        let Some(probe) = non_ascii_roundtrip_probe(charset) else {
            continue;
        };
        let expected = format!("SELECT '{probe}'");
        let wire = encoding.encode(&expected).unwrap().into_owned();
        let expected_query = expected.clone();
        TestingShim::new(
            |_, _| unreachable!(),
            move |query| {
                assert_eq!(query, expected_query);
                41
            },
            |_, _, _| unreachable!(),
            |_| unreachable!(),
            |_, _, _| unreachable!(),
        )
        .with_client_encoding(encoding)
        .test(move |db| {
            Box::pin(async move {
                db.write_command_data(Command::COM_STMT_PREPARE, &wire)
                    .await
                    .unwrap();
                let packet = db.read_packet().await.unwrap();
                assert_eq!(packet[0], 0x00, "expected prepare OK packet for {encoding}");
            })
        })
        .await;
    }
}

#[tokio::test]
async fn single_byte_init_db_is_decoded() {
    for &charset in SingleByteCharset::ALL {
        let encoding = Encoding::SingleByte(charset);
        let Some(probe) = non_ascii_roundtrip_probe(charset) else {
            continue;
        };
        let expected = probe.to_string();
        let wire = encoding.encode(&expected).unwrap().into_owned();
        let expected_schema = expected.clone();
        TestingShim::new(
            |_, _| unreachable!(),
            |_| unreachable!(),
            |_, _, _| unreachable!(),
            move |schema| {
                assert_eq!(schema, expected_schema);
                Box::pin(async move { Ok(()) })
            },
            |_, _, _| unreachable!(),
        )
        .with_client_encoding(encoding)
        .test(move |db| {
            Box::pin(async move {
                db.write_command_data(Command::COM_INIT_DB, &wire)
                    .await
                    .unwrap();
                let packet = db.read_packet().await.unwrap();
                assert_eq!(packet[0], 0x00, "expected OK packet for {encoding}");
            })
        })
        .await;
    }
}

#[tokio::test]
async fn unsupported_encoding_query_falls_back_to_utf8() {
    for encoding in [Encoding::Binary, Encoding::OtherMySql(999)] {
        TestingShim::new(
            |query, w| {
                assert_eq!(query, "SELECT 'Não'");
                Box::pin(async move { w.completed(0, 0, None, 0, &[]).await })
            },
            |_| unreachable!(),
            |_, _, _| unreachable!(),
            |_| unreachable!(),
            |_, _, _| unreachable!(),
        )
        .with_client_encoding(encoding)
        .test(|db| {
            Box::pin(async move {
                db.write_command_data(Command::COM_QUERY, "SELECT 'Não'")
                    .await
                    .unwrap();
                let packet = db.read_packet().await.unwrap();
                assert_eq!(packet[0], 0x00, "expected OK packet");
            })
        })
        .await;
    }
}

#[tokio::test]
async fn it_pings() {
    TestingShim::new(
        |_, _| unreachable!(),
        |_| unreachable!(),
        |_, _, _| unreachable!(),
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .test(|db| Box::pin(async move { assert!(db.ping().await.is_ok()) }))
    .await;
}

#[tokio::test]
async fn empty_response() {
    TestingShim::new(
        |_, w| Box::pin(async move { w.completed(0, 0, None, 0, &[]).await }),
        |_| unreachable!(),
        |_, _, _| unreachable!(),
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .test(|db| {
        Box::pin(async move {
            assert_eq!(
                db.query::<Row, _>("SELECT a, b FROM foo")
                    .await
                    .unwrap()
                    .len(),
                0
            );
        })
    })
    .await;
}

#[tokio::test]
async fn no_columns() {
    TestingShim::new(
        move |_, w| Box::pin(async move { w.start(&[]).await?.finish().await }),
        |_| unreachable!(),
        |_, _, _| unreachable!(),
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .test(|db| {
        Box::pin(async move {
            assert_eq!(
                db.query::<Row, _>("SELECT a, b FROM foo")
                    .await
                    .unwrap()
                    .len(),
                0
            );
        })
    })
    .await;
}

#[tokio::test]
async fn no_columns_but_rows() {
    TestingShim::new(
        move |_, w| {
            Box::pin(async move {
                let mut w = w.start(&[]).await?;
                w.write_col(42i32)?;
                w.finish().await
            })
        },
        |_| unreachable!(),
        |_, _, _| unreachable!(),
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .test(|db| {
        Box::pin(async move {
            assert_eq!(
                db.query::<Row, _>("SELECT a, b FROM foo")
                    .await
                    .unwrap()
                    .len(),
                0
            );
        })
    })
    .await;
}

#[tokio::test]
async fn error_response() {
    let err = (ErrorKind::ER_NO, "clearly not");
    TestingShim::new(
        move |_, w| Box::pin(async move { w.error(err.0, err.1.as_bytes()).await }),
        |_| unreachable!(),
        |_, _, _| unreachable!(),
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .test(|db| {
        Box::pin(async move {
            if let mysql::Error::Server(e) = db
                .query::<Row, _>("SELECT a, b FROM foo")
                .await
                .unwrap_err()
            {
                assert_eq!(
                    e,
                    ServerError {
                        state: String::from_utf8(err.0.sqlstate().to_vec()).unwrap(),
                        message: err.1.to_owned(),
                        code: err.0 as u16,
                    },
                );
            } else {
                unreachable!();
            }
        })
    })
    .await;
}

#[tokio::test]
async fn it_queries_nulls() {
    TestingShim::new(
        |_, w| {
            let cols = [Column {
                schema: String::new(),
                table: String::new(),
                org_table: String::new(),
                column: "a".to_owned(),
                org_name: String::new(),
                coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
                column_length: 6,
                colflags: myc::constants::ColumnFlags::empty(),
                character_set: DEFAULT_CHARACTER_SET,
                decimals: 0,
            }];
            Box::pin(async move {
                let mut w = w.start(&cols).await?;
                w.write_col(None::<i16>)?;
                w.finish().await
            })
        },
        |_| unreachable!(),
        |_, _, _| unreachable!(),
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .test(|db| {
        Box::pin(async move {
            let res = db.query::<Row, _>("SELECT a, b FROM foo").await.unwrap();
            let row = res.first().unwrap();
            assert_eq!(row.get(0), Some(mysql::Value::NULL));
        })
    })
    .await;
}

#[tokio::test]
async fn it_queries() {
    TestingShim::new(
        |_, w| {
            let cols = [Column {
                schema: String::new(),
                table: String::new(),
                org_table: String::new(),
                column: "a".to_owned(),
                org_name: String::new(),
                coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
                column_length: 6,
                colflags: myc::constants::ColumnFlags::empty(),
                character_set: DEFAULT_CHARACTER_SET,
                decimals: 0,
            }];
            Box::pin(async move {
                let mut w = w.start(&cols).await?;
                w.write_col(1024i16)?;
                w.finish().await
            })
        },
        |_| unreachable!(),
        |_, _, _| unreachable!(),
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .test(|db| {
        Box::pin(async move {
            let res = db.query::<Row, _>("SELECT a, b FROM foo").await.unwrap();
            let row = res.first().unwrap();
            assert_eq!(row.get(0), Some(1024));
        })
    })
    .await;
}

#[tokio::test]
async fn multi_result() {
    TestingShim::new(
        |_, w| {
            let cols = [Column {
                schema: String::new(),
                table: String::new(),
                org_table: String::new(),
                column: "a".to_owned(),
                org_name: String::new(),
                coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
                column_length: 6,
                colflags: myc::constants::ColumnFlags::empty(),
                character_set: DEFAULT_CHARACTER_SET,
                decimals: 0,
            }];
            Box::pin(async move {
                let mut row = w.start(&cols).await?;
                row.write_col(1024i16)?;
                let w = row.finish_one().await?;
                let mut row = w.start(&cols).await?;
                row.write_col(1025i16)?;
                row.finish().await
            })
        },
        |_| unreachable!(),
        |_, _, _| unreachable!(),
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .test(|db| {
        Box::pin(async move {
            let mut result = db
                .query_iter("SELECT a FROM foo; SELECT a FROM foo")
                .await
                .unwrap();

            let mut stream1 = result.stream::<u16>().await.unwrap().unwrap();
            let row1 = stream1.next().await.unwrap().unwrap();
            assert_eq!(row1, 1024_u16);
            drop(stream1);
            let mut stream2 = result.stream::<u16>().await.unwrap().unwrap();
            let row2 = stream2.next().await.unwrap().unwrap();
            assert_eq!(row2, 1025_u16);
            drop(stream2);
        })
    })
    .await;
}

#[tokio::test]
async fn it_queries_many_rows() {
    TestingShim::new(
        |_, w| {
            let cols = [
                Column {
                    schema: String::new(),
                    table: String::new(),
                    org_table: String::new(),
                    column: "a".to_owned(),
                    org_name: String::new(),
                    coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
                    column_length: 6,
                    colflags: myc::constants::ColumnFlags::empty(),
                    character_set: DEFAULT_CHARACTER_SET,
                    decimals: 0,
                },
                Column {
                    schema: String::new(),
                    table: String::new(),
                    org_table: String::new(),
                    column: "b".to_owned(),
                    org_name: String::new(),
                    coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
                    column_length: 6,
                    colflags: myc::constants::ColumnFlags::empty(),
                    character_set: DEFAULT_CHARACTER_SET,
                    decimals: 0,
                },
            ];
            Box::pin(async move {
                let mut w = w.start(&cols).await?;
                w.write_col(1024i16)?;
                w.write_col(1025i16)?;
                w.end_row().await?;
                w.write_row(&[1024i16, 1025i16]).await?;
                w.finish().await
            })
        },
        |_| unreachable!(),
        |_, _, _| unreachable!(),
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .test(|db| {
        Box::pin(async move {
            let mut rows = 0;
            let mut result = db.query_iter("SELECT a, b FROM foo").await.unwrap();
            while let Ok(Some(row)) = result.next().await {
                assert_eq!(row.get::<i16, _>(0), Some(1024));
                assert_eq!(row.get::<i16, _>(1), Some(1025));
                rows += 1;
            }
            assert_eq!(rows, 2);
        })
    })
    .await;
}

#[tokio::test]
async fn it_prepares() {
    let cols = vec![Column {
        schema: String::new(),
        table: String::new(),
        org_table: String::new(),
        column: "a".to_owned(),
        org_name: String::new(),
        coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
        column_length: 6,
        colflags: myc::constants::ColumnFlags::empty(),
        character_set: DEFAULT_CHARACTER_SET,
        decimals: 0,
    }];
    let cols2 = cols.clone();
    let params = vec![Column {
        schema: String::new(),
        table: String::new(),
        org_table: String::new(),
        column: "c".to_owned(),
        org_name: String::new(),
        coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
        column_length: 6,
        colflags: myc::constants::ColumnFlags::empty(),
        character_set: DEFAULT_CHARACTER_SET,
        decimals: 0,
    }];

    TestingShim::new(
        |_, _| unreachable!(),
        |q| {
            assert_eq!(q, "SELECT a FROM b WHERE c = ?");
            41
        },
        move |stmt, params, w| {
            assert_eq!(stmt, 41);
            assert_eq!(params.len(), 1);
            // rust-mysql sends all numbers as LONGLONG
            assert_eq!(
                params[0].coltype,
                myc::constants::ColumnType::MYSQL_TYPE_LONGLONG
            );
            assert_eq!(
                std::convert::TryInto::<i8>::try_into(params[0].value)
                    .expect("Error calling try_into"),
                42i8
            );

            let cols = cols.clone();
            Box::pin(async move {
                let mut w = w.start(&cols).await?;
                w.write_col(1024i16)?;
                w.finish().await
            })
        },
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .with_params(params)
    .with_columns(cols2)
    .test(|db| {
        Box::pin(async move {
            let res = db
                .exec::<Row, _, _>("SELECT a FROM b WHERE c = ?", (42i16,))
                .await
                .unwrap();
            let row = res.first().unwrap();
            assert_eq!(row.get::<i16, _>(0), Some(1024i16));
        })
    })
    .await;
}

#[tokio::test]
async fn insert_exec() {
    let params = vec![
        Column {
            schema: String::new(),
            table: String::new(),
            org_table: String::new(),
            column: "username".to_owned(),
            org_name: String::new(),
            coltype: myc::constants::ColumnType::MYSQL_TYPE_VARCHAR,
            column_length: 6,
            colflags: myc::constants::ColumnFlags::empty(),
            character_set: DEFAULT_CHARACTER_SET,
            decimals: 0,
        },
        Column {
            schema: String::new(),
            table: String::new(),
            org_table: String::new(),
            column: "email".to_owned(),
            org_name: String::new(),
            coltype: myc::constants::ColumnType::MYSQL_TYPE_VARCHAR,
            column_length: 6,
            colflags: myc::constants::ColumnFlags::empty(),
            character_set: DEFAULT_CHARACTER_SET,
            decimals: 0,
        },
        Column {
            schema: String::new(),
            table: String::new(),
            org_table: String::new(),
            column: "pw".to_owned(),
            org_name: String::new(),
            coltype: myc::constants::ColumnType::MYSQL_TYPE_VARCHAR,
            column_length: 6,
            colflags: myc::constants::ColumnFlags::empty(),
            character_set: DEFAULT_CHARACTER_SET,
            decimals: 0,
        },
        Column {
            schema: String::new(),
            table: String::new(),
            org_table: String::new(),
            column: "created".to_owned(),
            org_name: String::new(),
            coltype: myc::constants::ColumnType::MYSQL_TYPE_DATETIME,
            column_length: 19,
            colflags: myc::constants::ColumnFlags::empty(),
            character_set: DEFAULT_CHARACTER_SET,
            decimals: 0,
        },
        Column {
            schema: String::new(),
            table: String::new(),
            org_table: String::new(),
            column: "session".to_owned(),
            org_name: String::new(),
            coltype: myc::constants::ColumnType::MYSQL_TYPE_VARCHAR,
            column_length: 6,
            colflags: myc::constants::ColumnFlags::empty(),
            character_set: DEFAULT_CHARACTER_SET,
            decimals: 0,
        },
        Column {
            schema: String::new(),
            table: String::new(),
            org_table: String::new(),
            column: "rss".to_owned(),
            org_name: String::new(),
            coltype: myc::constants::ColumnType::MYSQL_TYPE_VARCHAR,
            column_length: 6,
            colflags: myc::constants::ColumnFlags::empty(),
            character_set: DEFAULT_CHARACTER_SET,
            decimals: 0,
        },
        Column {
            schema: String::new(),
            table: String::new(),
            org_table: String::new(),
            column: "mail".to_owned(),
            org_name: String::new(),
            coltype: myc::constants::ColumnType::MYSQL_TYPE_VARCHAR,
            column_length: 6,
            colflags: myc::constants::ColumnFlags::empty(),
            character_set: DEFAULT_CHARACTER_SET,
            decimals: 0,
        },
    ];

    TestingShim::new(
        |_, _| unreachable!(),
        |_| 1,
        move |_, params, w| {
            assert_eq!(params.len(), 7);
            assert_eq!(
                params[0].coltype,
                myc::constants::ColumnType::MYSQL_TYPE_VAR_STRING
            );
            assert_eq!(
                params[1].coltype,
                myc::constants::ColumnType::MYSQL_TYPE_VAR_STRING
            );
            assert_eq!(
                params[2].coltype,
                myc::constants::ColumnType::MYSQL_TYPE_VAR_STRING
            );
            assert_eq!(
                params[3].coltype,
                myc::constants::ColumnType::MYSQL_TYPE_DATETIME
            );
            assert_eq!(
                params[4].coltype,
                myc::constants::ColumnType::MYSQL_TYPE_VAR_STRING
            );
            assert_eq!(
                params[5].coltype,
                myc::constants::ColumnType::MYSQL_TYPE_VAR_STRING
            );
            assert_eq!(
                params[6].coltype,
                myc::constants::ColumnType::MYSQL_TYPE_VAR_STRING
            );
            assert_eq!(
                std::convert::TryInto::<&str>::try_into(params[0].value)
                    .expect("Error calling try_into"),
                "user199"
            );
            assert_eq!(
                std::convert::TryInto::<&str>::try_into(params[1].value)
                    .expect("Error calling try_into"),
                "user199@example.com"
            );
            assert_eq!(
                std::convert::TryInto::<&str>::try_into(params[2].value)
                    .expect("Error calling try_into"),
                "$2a$10$Tq3wrGeC0xtgzuxqOlc3v.07VTUvxvwI70kuoVihoO2cE5qj7ooka"
            );
            assert_eq!(
                std::convert::TryInto::<chrono::NaiveDateTime>::try_into(params[3].value)
                    .expect("Error calling try_into"),
                chrono::NaiveDate::from_ymd_opt(2018, 4, 6)
                    .unwrap()
                    .and_hms_opt(13, 0, 56)
                    .unwrap()
            );
            assert_eq!(
                std::convert::TryInto::<&str>::try_into(params[4].value)
                    .expect("Error calling try_into"),
                "token199"
            );
            assert_eq!(
                std::convert::TryInto::<&str>::try_into(params[5].value)
                    .expect("Error calling try_into"),
                "rsstoken199"
            );
            assert_eq!(
                std::convert::TryInto::<&str>::try_into(params[6].value)
                    .expect("Error calling try_into"),
                "mtok199"
            );

            Box::pin(async move { w.completed(42, 1, None, 0, &[]).await })
        },
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .with_params(params)
    .test(|db| {
        Box::pin(async move {
            db.exec::<Row, _, _>(
                "INSERT INTO `users` \
                 (`username`, `email`, `password_digest`, `created_at`, \
                 `session_token`, `rss_token`, `mailing_list_token`) \
                 VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    "user199",
                    "user199@example.com",
                    "$2a$10$Tq3wrGeC0xtgzuxqOlc3v.07VTUvxvwI70kuoVihoO2cE5qj7ooka",
                    mysql::Value::Date(2018, 4, 6, 13, 0, 56, 0),
                    "token199",
                    "rsstoken199",
                    "mtok199",
                ),
            )
            .await
            .unwrap();
            assert_eq!(db.affected_rows(), 42);
            assert_eq!(db.last_insert_id(), Some(1));
        })
    })
    .await;
}

#[tokio::test]
async fn send_long() {
    let cols = vec![Column {
        schema: String::new(),
        table: String::new(),
        org_table: String::new(),
        column: "a".to_owned(),
        org_name: String::new(),
        coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
        column_length: 6,
        colflags: myc::constants::ColumnFlags::empty(),
        character_set: DEFAULT_CHARACTER_SET,
        decimals: 0,
    }];
    let cols2 = cols.clone();
    let params = vec![Column {
        schema: String::new(),
        table: String::new(),
        org_table: String::new(),
        column: "c".to_owned(),
        org_name: String::new(),
        coltype: myc::constants::ColumnType::MYSQL_TYPE_BLOB,
        column_length: 65535,
        colflags: myc::constants::ColumnFlags::empty(),
        character_set: DEFAULT_CHARACTER_SET,
        decimals: 0,
    }];

    TestingShim::new(
        |_, _| unreachable!(),
        |q| {
            assert_eq!(q, "SELECT a FROM b WHERE c = ?");
            41
        },
        move |stmt, params, w| {
            assert_eq!(stmt, 41);
            assert_eq!(params.len(), 1);
            // rust-mysql sends all strings as VAR_STRING
            assert_eq!(
                params[0].coltype,
                myc::constants::ColumnType::MYSQL_TYPE_VAR_STRING
            );
            assert_eq!(
                std::convert::TryInto::<&[u8]>::try_into(params[0].value)
                    .expect("Error calling try_into"),
                b"Hello world"
            );

            let cols = cols.clone();
            Box::pin(async move {
                let mut w = w.start(&cols).await?;
                w.write_col(1024i16)?;
                w.finish().await
            })
        },
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .with_params(params)
    .with_columns(cols2)
    .test(|db| {
        Box::pin(async move {
            let res = db
                .exec::<Row, _, _>("SELECT a FROM b WHERE c = ?", (b"Hello world",))
                .await
                .unwrap();
            let row = res.first().unwrap();
            assert_eq!(row.get::<i16, _>(0), Some(1024i16));
        })
    })
    .await;
}

#[tokio::test]
async fn it_prepares_many() {
    let cols = vec![
        Column {
            schema: String::new(),
            table: String::new(),
            org_table: String::new(),
            column: "a".to_owned(),
            org_name: String::new(),
            coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
            column_length: 6,
            colflags: myc::constants::ColumnFlags::empty(),
            character_set: DEFAULT_CHARACTER_SET,
            decimals: 0,
        },
        Column {
            schema: String::new(),
            table: String::new(),
            org_table: String::new(),
            column: "b".to_owned(),
            org_name: String::new(),
            coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
            column_length: 6,
            colflags: myc::constants::ColumnFlags::empty(),
            character_set: DEFAULT_CHARACTER_SET,
            decimals: 0,
        },
    ];
    let cols2 = cols.clone();

    TestingShim::new(
        |_, _| unreachable!(),
        |q| {
            assert_eq!(q, "SELECT a, b FROM x");
            41
        },
        move |stmt, params, w| {
            assert_eq!(stmt, 41);
            assert_eq!(params.len(), 0);

            let cols = cols.clone();
            Box::pin(async move {
                let mut w = w.start(&cols).await?;
                w.write_col(1024i16)?;
                w.write_col(1025i16)?;
                w.end_row().await?;
                w.write_row(&[1024i16, 1025i16]).await?;
                w.finish().await
            })
        },
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .with_params(Vec::new())
    .with_columns(cols2)
    .test(|db| {
        Box::pin(async move {
            let mut rows = 0;
            for row in db
                .exec::<Row, _, _>("SELECT a, b FROM x", ())
                .await
                .unwrap()
            {
                assert_eq!(row.get::<i16, _>(0), Some(1024));
                assert_eq!(row.get::<i16, _>(1), Some(1025));
                rows += 1;
            }
            assert_eq!(rows, 2);
        })
    })
    .await;
}

#[tokio::test]
async fn prepared_empty() {
    let cols = vec![Column {
        schema: String::new(),
        table: String::new(),
        org_table: String::new(),
        column: "a".to_owned(),
        org_name: String::new(),
        coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
        column_length: 6,
        colflags: myc::constants::ColumnFlags::empty(),
        character_set: DEFAULT_CHARACTER_SET,
        decimals: 0,
    }];
    let cols2 = cols;
    let params = vec![Column {
        schema: String::new(),
        table: String::new(),
        org_table: String::new(),
        column: "c".to_owned(),
        org_name: String::new(),
        coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
        column_length: 6,
        colflags: myc::constants::ColumnFlags::empty(),
        character_set: DEFAULT_CHARACTER_SET,
        decimals: 0,
    }];

    TestingShim::new(
        |_, _| unreachable!(),
        |_| 0,
        move |_, params, w| {
            assert!(!params.is_empty());
            Box::pin(async move { w.completed(0, 0, None, 0, &[]).await })
        },
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .with_params(params)
    .with_columns(cols2)
    .test(|db| {
        Box::pin(async move {
            assert_eq!(
                db.exec::<Row, _, _>("SELECT a FROM b WHERE c = ?", (42i16,))
                    .await
                    .unwrap()
                    .len(),
                0
            );
        })
    })
    .await;
}

#[tokio::test]
async fn prepared_no_params() {
    let cols = vec![Column {
        schema: String::new(),
        table: String::new(),
        org_table: String::new(),
        column: "a".to_owned(),
        org_name: String::new(),
        coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
        column_length: 6,
        colflags: myc::constants::ColumnFlags::empty(),
        character_set: DEFAULT_CHARACTER_SET,
        decimals: 0,
    }];
    let cols2 = cols.clone();
    let params = vec![];

    TestingShim::new(
        |_, _| unreachable!(),
        |_| 0,
        move |_, params, w| {
            assert!(params.is_empty());
            let cols = cols.clone();
            Box::pin(async move {
                let mut w = w.start(&cols).await?;
                w.write_col(1024i16)?;
                w.finish().await
            })
        },
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .with_params(params)
    .with_columns(cols2)
    .test(|db| {
        Box::pin(async move {
            let res = db.exec::<Row, _, _>("foo", ()).await.unwrap();
            let row = res.first().unwrap();
            assert_eq!(row.get::<i16, _>(0), Some(1024i16));
        })
    })
    .await;
}

#[tokio::test]
async fn prepared_nulls() {
    let cols = vec![
        Column {
            schema: String::new(),
            table: String::new(),
            org_table: String::new(),
            column: "a".to_owned(),
            org_name: String::new(),
            coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
            column_length: 6,
            colflags: myc::constants::ColumnFlags::empty(),
            character_set: DEFAULT_CHARACTER_SET,
            decimals: 0,
        },
        Column {
            schema: String::new(),
            table: String::new(),
            org_table: String::new(),
            column: "b".to_owned(),
            org_name: String::new(),
            coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
            column_length: 6,
            colflags: myc::constants::ColumnFlags::empty(),
            character_set: DEFAULT_CHARACTER_SET,
            decimals: 0,
        },
    ];
    let cols2 = cols.clone();
    let params = vec![
        Column {
            schema: String::new(),
            table: String::new(),
            org_table: String::new(),
            column: "c".to_owned(),
            org_name: String::new(),
            coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
            column_length: 6,
            colflags: myc::constants::ColumnFlags::empty(),
            character_set: DEFAULT_CHARACTER_SET,
            decimals: 0,
        },
        Column {
            schema: String::new(),
            table: String::new(),
            org_table: String::new(),
            column: "d".to_owned(),
            org_name: String::new(),
            coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
            column_length: 6,
            colflags: myc::constants::ColumnFlags::empty(),
            character_set: DEFAULT_CHARACTER_SET,
            decimals: 0,
        },
    ];

    TestingShim::new(
        |_, _| unreachable!(),
        |_| 0,
        move |_, params, w| {
            assert_eq!(params.len(), 2);
            assert!(params[0].value.is_null());
            assert!(!params[1].value.is_null());
            assert_eq!(
                params[0].coltype,
                myc::constants::ColumnType::MYSQL_TYPE_NULL
            );
            // rust-mysql sends all numbers as LONGLONG :'(
            assert_eq!(
                params[1].coltype,
                myc::constants::ColumnType::MYSQL_TYPE_LONGLONG
            );
            assert_eq!(
                std::convert::TryInto::<i8>::try_into(params[1].value)
                    .expect("Error calling try_into"),
                42i8
            );

            let cols = cols.clone();
            Box::pin(async move {
                let mut w = w.start(&cols).await?;
                w.write_row(vec![None::<i16>, Some(42)]).await?;
                w.finish().await
            })
        },
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .with_params(params)
    .with_columns(cols2)
    .test(|db| {
        Box::pin(async move {
            let res = db
                .exec::<Row, _, _>(
                    "SELECT a, b FROM x WHERE c = ? AND d = ?",
                    (mysql::Value::NULL, 42),
                )
                .await
                .unwrap();
            let row = res.first().unwrap();
            assert_eq!(row.as_ref(0), Some(&mysql::Value::NULL));
            assert_eq!(row.get::<i16, _>(1), Some(42));
        })
    })
    .await;
}

#[tokio::test]
async fn prepared_no_rows() {
    let cols = vec![Column {
        schema: String::new(),
        table: String::new(),
        org_table: String::new(),
        column: "a".to_owned(),
        org_name: String::new(),
        coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
        column_length: 6,
        colflags: myc::constants::ColumnFlags::empty(),
        character_set: DEFAULT_CHARACTER_SET,
        decimals: 0,
    }];
    let cols2 = cols.clone();
    TestingShim::new(
        |_, _| unreachable!(),
        |_| 0,
        move |_, _, w| {
            let cols = cols.clone();
            Box::pin(async move { w.start(&cols[..]).await?.finish().await })
        },
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .with_columns(cols2)
    .test(|db| {
        Box::pin(async move {
            assert_eq!(
                db.exec::<Row, _, _>("SELECT a, b FROM foo", ())
                    .await
                    .unwrap()
                    .len(),
                0
            );
        })
    })
    .await;
}

#[tokio::test]
async fn prepared_no_cols_but_rows() {
    TestingShim::new(
        |_, _| unreachable!(),
        |_| 0,
        move |_, _, w| {
            Box::pin(async move {
                let mut w = w.start(&[]).await?;
                w.write_col(42)?;
                w.finish().await
            })
        },
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .test(|db| {
        Box::pin(async move {
            assert_eq!(
                db.exec::<Row, _, _>("SELECT a, b FROM foo", ())
                    .await
                    .unwrap()
                    .len(),
                0
            );
        })
    })
    .await;
}

#[tokio::test]
async fn prepared_no_cols() {
    TestingShim::new(
        |_, _| unreachable!(),
        |_| 0,
        move |_, _, w| Box::pin(async move { w.start(&[]).await?.finish().await }),
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .test(|db| {
        Box::pin(async move {
            assert_eq!(
                db.exec::<Row, _, _>("SELECT a, b FROM foo", ())
                    .await
                    .unwrap()
                    .len(),
                0
            );
        })
    })
    .await;
}

#[tokio::test]
async fn really_long_query() {
    let long = "CREATE TABLE `stories` (`id` int unsigned NOT NULL AUTO_INCREMENT PRIMARY KEY, `always_null` int, `created_at` datetime, `user_id` int unsigned, `url` varchar(250) DEFAULT '', `title` varchar(150) DEFAULT '' NOT NULL, `description` mediumtext, `short_id` varchar(6) DEFAULT '' NOT NULL, `is_expired` tinyint(1) DEFAULT 0 NOT NULL, `is_moderated` tinyint(1) DEFAULT 0 NOT NULL, `markeddown_description` mediumtext, `story_cache` mediumtext, `merged_story_id` int, `unavailable_at` datetime, `twitter_id` varchar(20), `user_is_author` tinyint(1) DEFAULT 0,  INDEX `index_stories_on_created_at`  (`created_at`), fulltext INDEX `index_stories_on_description`  (`description`),   INDEX `is_idxes`  (`is_expired`, `is_moderated`),  INDEX `index_stories_on_is_expired`  (`is_expired`),  INDEX `index_stories_on_is_moderated`  (`is_moderated`),  INDEX `index_stories_on_merged_story_id`  (`merged_story_id`), UNIQUE INDEX `unique_short_id`  (`short_id`), fulltext INDEX `index_stories_on_story_cache`  (`story_cache`), fulltext INDEX `index_stories_on_title`  (`title`),  INDEX `index_stories_on_twitter_id`  (`twitter_id`),  INDEX `url`  (`url`(191)),  INDEX `index_stories_on_user_id`  (`user_id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;";
    TestingShim::new(
        move |q, w| {
            assert_eq!(q, long);
            Box::pin(async move { w.start(&[]).await?.finish().await })
        },
        |_| 0,
        |_, _, _| unreachable!(),
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .test(move |db| {
        Box::pin(async move {
            db.query::<Row, _>(long).await.unwrap();
        })
    })
    .await;
}

/// Regression test for REA-6058: queries larger than MAX_PACKET_CHUNK_SIZE (16MB) are split into
/// multiple MySQL protocol segments. The server must use the correct sequence number (accounting
/// for all segments) when sending the response. Previously, the server used `first_seq + 1`
/// instead of `first_seq + num_segments`, causing "packet out of order" on the client.
#[tokio::test]
async fn large_packet_query_response_seq() {
    // Build a query that exceeds 16MB (MAX_PACKET_CHUNK_SIZE = 16_777_215).
    // We use a simple SELECT with a huge comment to avoid any parsing complexity.
    let padding = "x".repeat(17_000_000);
    let query = format!("SELECT 1 /* {padding} */");
    let expected_len = query.len();

    TestingShim::new(
        move |q, w| {
            // Verify the server received the full query
            assert_eq!(q.len(), expected_len);
            Box::pin(async move { w.completed(0, 0, None, 0, &[]).await })
        },
        |_| 0,
        |_, _, _| unreachable!(),
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .test_with_opts(
        move |db| {
            Box::pin(async move {
                // This would fail with "packet out of order" before the fix because the server
                // response had seq=1 (based on first chunk) instead of seq=2 (after both chunks).
                db.query_drop(&query).await.unwrap();
            })
        },
        "max_allowed_packet=67108864",
    )
    .await;
}

/// Cached column definitions also start the response after every segment of a multi-packet
/// command, as in `large_packet_query_response_seq`.
#[tokio::test]
async fn large_packet_query_cached_columns_response_seq() {
    let padding = "x".repeat(17_000_000);
    let query = format!("SELECT a /* {padding} */");

    TestingShim::new(
        |_, w| {
            let cols = [Column {
                schema: String::new(),
                table: String::new(),
                org_table: String::new(),
                column: "a".to_owned(),
                org_name: String::new(),
                coltype: myc::constants::ColumnType::MYSQL_TYPE_SHORT,
                column_length: 6,
                colflags: myc::constants::ColumnFlags::empty(),
                character_set: DEFAULT_CHARACTER_SET,
                decimals: 0,
            }];
            let cached: Arc<[u8]> =
                mysql_srv::prepare_column_definitions(&cols, Encoding::Utf8).into();
            Box::pin(async move {
                let mut w = w.start_with_cache(&cols, cached).await?;
                w.write_col(1i16)?;
                w.finish().await
            })
        },
        |_| 0,
        |_, _, _| unreachable!(),
        |_| unreachable!(),
        move |_, _, _| unreachable!(),
    )
    .test_with_opts(
        move |db| {
            Box::pin(async move {
                let rows: Vec<i16> = db.query(&query).await.unwrap();
                assert_eq!(rows, vec![1]);
            })
        },
        "max_allowed_packet=67108864",
    )
    .await;
}

fn ensure_auth_keys() {
    let _ = AuthKeys::initialize(None);
}

/// Helper: spin up a server that uses `caching_sha2_password` and accepts
/// `num_connections` sequential connections, then connect with `mysql_async`.
///
/// The closure receives a list of connection URLs for each accepted
/// connection. For single-connection tests pass `num_connections = 1`.
async fn sha2_test_server<F, Fut>(
    user: &str,
    password: &str,
    auth_cache: Arc<AuthCache>,
    num_connections: usize,
    test_fn: F,
) where
    F: FnOnce(u16, Arc<AuthCache>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    ensure_auth_keys();

    let listener = net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("local_addr").port();

    listener
        .set_nonblocking(true)
        .expect("couldn't set nonblocking");
    let listener = TcpListener::from_std(listener).expect("from_std");

    let stored_user = user.to_string();
    let stored_password = password.to_string();
    let server_cache = Arc::clone(&auth_cache);

    let server_handle = tokio::spawn(async move {
        for _ in 0..num_connections {
            let (socket, _) = listener.accept().await.expect("accept");
            let user = stored_user.clone();
            let pass = stored_password.clone();
            let cache = Arc::clone(&server_cache);

            let shim = TestingShim::new(
                move |_, w| Box::pin(async move { w.completed(0, 0, None, 0, &[]).await }),
                |_| 0,
                |_, _, _| unreachable!(),
                |_| Box::pin(async move { Ok(()) }),
                |_, _, _| Box::pin(async move { Ok(()) }),
            )
            .with_password_fn(move |username| {
                if username == user {
                    Some(pass.as_bytes().to_vec())
                } else {
                    None
                }
            });

            MySqlIntermediary::run_on_tcp(
                shim,
                socket,
                false,
                None,
                TlsMode::Optional,
                cache,
                AuthPlugin::Sha2(CachingSha2Password),
                DEFAULT_CONNECT_TIMEOUT,
            )
            .await
            .expect("server run");
        }
    });

    let test_handle = tokio::spawn(test_fn(port, auth_cache));
    test_handle.await.expect("test_fn");
    server_handle.await.expect("server");
}

/// T1: Connect with caching_sha2_password over non-TLS (RSA key exchange).
#[tokio::test]
#[ignore = "full-auth path disabled to avoid RUSTSEC-2023-0071; see mysql-srv/src/authentication.rs"]
async fn sha2_rsa_key_exchange() {
    let cache = AuthCache::new();
    sha2_test_server("user", "password", cache, 1, |port, _cache| async move {
        let url = format!("mysql://user:password@127.0.0.1:{port}?prefer_socket=false");
        let mut db = mysql::Conn::new(mysql::Opts::from_url(&url).expect("url"))
            .await
            .expect("connect");
        assert!(db.ping().await.is_ok());
        drop(db);
    })
    .await;
}

/// T5: Wrong password is rejected.
#[tokio::test]
async fn sha2_wrong_password_rejected() {
    let cache = AuthCache::new();
    sha2_test_server("user", "password", cache, 1, |port, _cache| async move {
        let url = format!("mysql://user:wrong@127.0.0.1:{port}?prefer_socket=false");
        let res = mysql::Conn::new(mysql::Opts::from_url(&url).expect("url")).await;
        assert!(res.is_err(), "connection with wrong password should fail");
    })
    .await;
}

/// T3: First connection populates the cache, second uses fast-auth.
#[tokio::test]
#[ignore = "full-auth path disabled to avoid RUSTSEC-2023-0071; see mysql-srv/src/authentication.rs"]
async fn sha2_cache_population_then_fast_auth() {
    let cache = AuthCache::new();
    sha2_test_server("user", "password", cache, 2, |port, _cache| async move {
        let url = format!("mysql://user:password@127.0.0.1:{port}?prefer_socket=false");

        // First connection: full auth (cache miss -> RSA exchange)
        let mut db1 = mysql::Conn::new(mysql::Opts::from_url(&url).expect("url"))
            .await
            .expect("first connect");
        assert!(db1.ping().await.is_ok());
        drop(db1);

        // Second connection: fast auth (cache hit)
        let mut db2 = mysql::Conn::new(mysql::Opts::from_url(&url).expect("url"))
            .await
            .expect("second connect (fast auth)");
        assert!(db2.ping().await.is_ok());
        drop(db2);
    })
    .await;
}

/// A password the cache accepts is rejected when the stored passwords no longer include it.
#[tokio::test]
async fn sha2_fast_auth_rejects_password_missing_from_stored() {
    let cache = AuthCache::new();
    cache.insert("user", &UserPasswords::new(b"newpw".to_vec()));
    sha2_test_server("user", "oldpw", cache, 1, |port, _cache| async move {
        let url = format!("mysql://user:newpw@127.0.0.1:{port}?prefer_socket=false");
        let res = mysql::Conn::new(mysql::Opts::from_url(&url).expect("url")).await;
        match res {
            Err(mysql::Error::Server(err)) => {
                assert_eq!(err.code, ErrorKind::ER_ACCESS_DENIED_ERROR as u16)
            }
            res => panic!("expected access denied, got {res:?}"),
        }
    })
    .await;
}

/// T6: Empty password allowed when server has no stored password.
#[tokio::test]
async fn sha2_empty_password_allowed() {
    let cache = AuthCache::new();
    // Server stores no password for "nopass" (password_for_username
    // returns None).
    sha2_test_server("nopass", "", cache, 1, |port, _cache| async move {
        let url = format!("mysql://nopass@127.0.0.1:{port}?prefer_socket=false");
        let mut db = mysql::Conn::new(mysql::Opts::from_url(&url).expect("url"))
            .await
            .expect("connect with empty password");
        assert!(db.ping().await.is_ok());
        drop(db);
    })
    .await;
}

/// T7: Empty password rejected when server has a stored password.
#[tokio::test]
async fn sha2_empty_password_rejected_when_stored_exists() {
    let cache = AuthCache::new();
    sha2_test_server("user", "password", cache, 1, |port, _cache| async move {
        let url = format!("mysql://user@127.0.0.1:{port}?prefer_socket=false");
        let res = mysql::Conn::new(mysql::Opts::from_url(&url).expect("url")).await;
        assert!(
            res.is_err(),
            "empty password should be rejected when server has stored password"
        );
    })
    .await;
}

/// T13: Failed authentication returns the correct error code (was
/// previously commented out).
#[tokio::test]
async fn failed_authentication() {
    let _ = AuthKeys::initialize(None);
    let listener = net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("local_addr").port();
    listener
        .set_nonblocking(true)
        .expect("couldn't set nonblocking");
    let listener = TcpListener::from_std(listener).expect("from_std");

    let server_handle = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.expect("accept");
        let shim = TestingShim::new(
            move |_, _| unreachable!(),
            move |_| unreachable!(),
            move |_, _, _| unreachable!(),
            move |_| unreachable!(),
            move |_, _, _| unreachable!(),
        );
        // Server ignores the result; the test validates the client error.
        let _ = MySqlIntermediary::run_on_tcp(
            shim,
            socket,
            false,
            None,
            TlsMode::Optional,
            AuthCache::new(),
            AuthPlugin::default(),
            DEFAULT_CONNECT_TIMEOUT,
        )
        .await;
    });

    let url = format!("mysql://user:bad_password@127.0.0.1:{port}");
    let res = mysql::Conn::new(mysql::Opts::from_url(&url).expect("url")).await;
    assert!(res.is_err());
    match res.unwrap_err() {
        mysql::Error::Server(err) => {
            assert_eq!(err.code, ErrorKind::ER_ACCESS_DENIED_ERROR as u16);
            assert_eq!(err.message, "Access denied for user user");
        }
        err => panic!("Expected mysql server error, got: {err:?}"),
    }

    server_handle.await.expect("server");
}

/// Holds back `held` and sends it in the same write as the next bytes written.
struct CoalesceNextWrite<S> {
    held: Vec<u8>,
    merged_len: Option<usize>,
    inner: S,
}

impl<S: AsyncRead + Unpin> AsyncRead for CoalesceNextWrite<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for CoalesceNextWrite<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.held.is_empty() && this.merged_len.is_none() {
            return Pin::new(&mut this.inner).poll_write(cx, buf);
        }
        let merged_len = *this.merged_len.get_or_insert_with(|| {
            this.held.extend_from_slice(buf);
            buf.len()
        });
        while !this.held.is_empty() {
            let n = std::task::ready!(Pin::new(&mut this.inner).poll_write(cx, &this.held))?;
            this.held.drain(..n);
        }
        this.merged_len = None;
        std::task::Poll::Ready(Ok(merged_len))
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// A MySQL client starts its TLS handshake right after the SSL request without waiting for a
/// reply, so the server can read both in a single read.
#[tokio::test]
async fn tls_handshake_sent_with_ssl_request() {
    let _ = AuthKeys::initialize(None);
    let acceptor = Arc::new(
        TlsAcceptor::from_pkcs12(
            include_bytes!("../../psql-srv/tests/tls_certs/keyStore.p12"),
            "password",
            &[],
        )
        .expect("acceptor"),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("local_addr").port();
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.expect("accept");
        let shim = TestingShim::new(
            move |_, _| unreachable!(),
            move |_| unreachable!(),
            move |_, _, _| unreachable!(),
            move |_| unreachable!(),
            move |_, _, _| unreachable!(),
        );
        let _ = MySqlIntermediary::run_on_tcp(
            shim,
            socket,
            false,
            Some(acceptor),
            TlsMode::Required,
            AuthCache::new(),
            AuthPlugin::default(),
            DEFAULT_CONNECT_TIMEOUT,
        )
        .await;
    });

    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect");
    let mut header = [0u8; 4];
    stream
        .read_exact(&mut header)
        .await
        .expect("greeting header");
    let len = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
    stream
        .read_exact(&mut vec![0; len])
        .await
        .expect("greeting");

    let capabilities = myc::constants::CapabilityFlags::CLIENT_SSL
        | myc::constants::CapabilityFlags::CLIENT_PROTOCOL_41
        | myc::constants::CapabilityFlags::CLIENT_SECURE_CONNECTION;
    let mut ssl_request = vec![32, 0, 0, 1];
    ssl_request.extend_from_slice(&capabilities.bits().to_le_bytes());
    ssl_request.extend_from_slice(&(16u32 << 20).to_le_bytes());
    ssl_request.push(DEFAULT_CHARACTER_SET as u8);
    ssl_request.extend_from_slice(&[0; 23]);
    let stream = CoalesceNextWrite {
        held: ssl_request,
        merged_len: None,
        inner: stream,
    };

    let connector = TlsConnector::from(Arc::new(
        get_tls_client_config(&ServerCertVerification::None).expect("client config"),
    ));
    let server_name = ServerName::try_from("localhost").expect("server name");
    tokio::time::timeout(
        Duration::from_secs(10),
        connector.connect(server_name, stream),
    )
    .await
    .expect("TLS handshake timed out")
    .expect("TLS handshake failed");
}

/// A client that stops responding during the handshake is disconnected once the connect timeout
/// expires.
#[tokio::test]
async fn handshake_times_out() {
    let _ = AuthKeys::initialize(None);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("local_addr").port();
    let server_handle = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.expect("accept");
        let shim = TestingShim::new(
            move |_, _| unreachable!(),
            move |_| unreachable!(),
            move |_, _, _| unreachable!(),
            move |_| unreachable!(),
            move |_, _, _| unreachable!(),
        );
        MySqlIntermediary::run_on_tcp(
            shim,
            socket,
            false,
            None,
            TlsMode::Optional,
            AuthCache::new(),
            AuthPlugin::default(),
            Duration::from_millis(100),
        )
        .await
    });

    // Read the greeting and never answer it.
    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect");
    let mut header = [0u8; 4];
    stream
        .read_exact(&mut header)
        .await
        .expect("greeting header");
    let len = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
    stream
        .read_exact(&mut vec![0; len])
        .await
        .expect("greeting");

    let result = tokio::time::timeout(Duration::from_secs(10), server_handle)
        .await
        .expect("server did not close the stalled connection")
        .expect("server task");
    assert!(result.is_err());
    let read = tokio::time::timeout(Duration::from_secs(10), stream.read(&mut [0; 1]))
        .await
        .expect("socket was not closed");
    assert_eq!(read.expect("read"), 0);
}
