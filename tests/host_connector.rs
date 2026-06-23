use std::{
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use wreq::connect::{BoxHostConnectFuture, BoxHostConnection, HostConnectTarget, HostConnector};

#[derive(Clone)]
struct RecordingConnector {
    local_addr: SocketAddr,
    targets: Arc<Mutex<Vec<HostConnectTarget>>>,
}

impl HostConnector for RecordingConnector {
    fn connect(&self, target: HostConnectTarget) -> BoxHostConnectFuture {
        let local_addr = self.local_addr;
        let targets = Arc::clone(&self.targets);
        Box::pin(async move {
            targets.lock().expect("targets lock").push(target);
            let stream = TcpStream::connect(local_addr).await?;
            Ok(Box::pin(stream) as BoxHostConnection)
        })
    }
}

#[tokio::test]
async fn host_connector_receives_original_host_without_dns_resolution()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let local_addr = listener.local_addr()?;
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await?;
        let mut request = Vec::new();
        let mut buffer = [0_u8; 1024];
        loop {
            let read = stream.read(&mut buffer).await?;
            if read == 0 {
                break;
            }
            request.extend_from_slice(&buffer[..read]);
            if request.windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }
        }
        stream
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok")
            .await?;
        Ok::<_, io::Error>(())
    });

    let targets = Arc::new(Mutex::new(Vec::new()));
    let connector = RecordingConnector {
        local_addr,
        targets: Arc::clone(&targets),
    };
    let client = wreq::Client::builder()
        .no_proxy()
        .host_connector(connector)
        .build()?;

    let body = client
        .get(format!(
            "http://example.test:{}/preserve-host",
            local_addr.port()
        ))
        .send()
        .await?
        .text()
        .await?;

    assert_eq!(body, "ok");
    server.await.expect("server task")?;

    let targets = targets.lock().expect("targets lock");
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0].host, "example.test");
    assert_eq!(targets[0].port, local_addr.port());
    Ok(())
}
