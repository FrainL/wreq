//! Custom connection hooks.

use std::{future::Future, io, pin::Pin, sync::Arc, time::Duration};

use tokio::io::{AsyncRead, AsyncWrite};

/// A boxed asynchronous connection returned by a custom host connector.
pub type BoxHostConnection = Pin<Box<dyn HostConnection>>;

/// A boxed future returned by a custom host connector.
pub type BoxHostConnectFuture = Pin<Box<dyn Future<Output = io::Result<BoxHostConnection>> + Send>>;

/// A shared custom host connector.
pub type DynHostConnector = Arc<dyn HostConnector>;

/// Target information passed to a custom host connector before TLS is negotiated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostConnectTarget {
    /// Original request host, before local DNS resolution.
    pub host: String,
    /// Target port, either explicit in the URL or implied by the URL scheme.
    pub port: u16,
    /// Configured connect timeout, if any.
    pub timeout: Option<Duration>,
}

/// Async stream returned by a custom host connector.
pub trait HostConnection: AsyncRead + AsyncWrite + Send + Sync + Unpin + 'static {}

impl<T> HostConnection for T where T: AsyncRead + AsyncWrite + Send + Sync + Unpin + 'static {}

/// Connector that receives the original request host and returns an established stream.
pub trait HostConnector: Send + Sync + 'static {
    /// Connect to the supplied host target.
    fn connect(&self, target: HostConnectTarget) -> BoxHostConnectFuture;
}

impl<T> HostConnector for Arc<T>
where
    T: HostConnector + ?Sized,
{
    fn connect(&self, target: HostConnectTarget) -> BoxHostConnectFuture {
        (**self).connect(target)
    }
}
