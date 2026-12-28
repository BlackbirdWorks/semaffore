//! Which client a connection needs, found as semaphore's library (`valkey-go` `NewClient`) finds it: unless one client
//! is forced, the server is asked for its cluster slots when the connection is dialled.

use glide::PipelineExt;
use semaffore_config::ValkeyConnection;

use crate::Failure;
use crate::{Client, GlideError, GlideOptions, Link, ValkeyValue, is_no_primary, pipe};

/// The client a connection is made with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[expect(
    clippy::redundant_pub_crate,
    reason = "unreachable_pub forbids a plain pub in a private module, and pub(super) reads as pub(crate) to clippy"
)]
pub(super) enum Topology {
    /// The standalone client, no question asked.
    Single,
    /// The cluster client.
    Cluster,
    /// Ask the server.
    Detect,
    /// Ask the server; several addresses that are no cluster are a primary and its replicas, for the standalone
    /// client. The topology of a code that names a read strategy.
    DetectOrSingle,
}

impl Topology {
    /// The code's `cluster` forces the cluster client; else `forceSingleClient` and a read-only endpoint force the
    /// standalone one. A read strategy of the code does not: a cluster is one also with replica reads, as for
    /// semaphore's library.
    pub(super) const fn of(conn: &ValkeyConnection, options: &GlideOptions) -> Self {
        if options.cluster {
            Self::Cluster
        } else if conn.force_single_client || options.read_only_endpoint {
            Self::Single
        } else if options.read_from.is_some() {
            Self::DetectOrSingle
        } else {
            Self::Detect
        }
    }
}

/// Asks the node at one address for the cluster slots, on a client of its own.
async fn slots(link: &Link, address: &(String, u16)) -> Result<bool, GlideError> {
    let one = Link {
        addresses: vec![address.clone()],
        // a cluster refuses a `SELECT` at the connect, so the question is asked in the first database
        db: 0,
        ..link.clone()
    };
    let client = match Box::pin(one.clone().standalone(false)).await {
        // a replica has no primary to find: the address is then trusted as given. Only then: that way of connecting
        // tells a refused login as a timeout.
        Err(err) if is_no_primary(&err) => {
            let replica = Link {
                read_only_endpoint: true,
                ..one
            };
            Box::pin(replica.standalone(false)).await?
        }
        other => other?,
    };
    let mut pipeline = pipe();
    pipeline.cmd("CLUSTER").arg("SLOTS");
    let replies: Vec<ValkeyValue> = pipeline.query_async(&client).await?;
    // the slots are a list; a server that answers anything else has none
    Ok(matches!(replies.first(), Some(ValkeyValue::Array(_))))
}

/// Is the server a cluster? The addresses are asked in turn until one answers.
///
/// # Errors
/// The error of the last address when none answered; the server's own reply when several addresses are given and they
/// are no cluster, as semaphore's client is then never made.
async fn is_cluster(link: &Link, replicas_given: bool) -> Result<bool, GlideError> {
    let mut last = GlideError::Configuration("no address".to_owned());
    for address in &link.addresses {
        match slots(link, address).await {
            Ok(cluster) => return Ok(cluster),
            Err(err)
                if Failure::says_no_cluster(&err)
                    && (replicas_given || link.addresses.len() == 1) =>
            {
                return Ok(false);
            }
            Err(err) => last = err,
        }
    }
    Err(last)
}

/// Makes the client of the topology, connected.
///
/// # Errors
/// The client error; a database number on a cluster, which GLIDE cannot select.
#[expect(
    clippy::redundant_pub_crate,
    reason = "unreachable_pub forbids a plain pub in a private module, and pub(super) reads as pub(crate) to clippy"
)]
pub(super) async fn connect(
    link: &Link,
    topology: Topology,
    name: &str,
) -> Result<Client, GlideError> {
    let cluster = match topology {
        Topology::Single => false,
        Topology::Cluster => true,
        Topology::Detect => Box::pin(is_cluster(link, false)).await?,
        Topology::DetectOrSingle => Box::pin(is_cluster(link, true)).await?,
    };
    if !cluster {
        return Box::pin(link.clone().standalone(false))
            .await
            .map(Client::Standalone);
    }
    if link.db != 0 {
        tracing::warn!(connection = %name, "the valkey server is a cluster: a database number (db) is not supported, the connection is not made");
        return Err(GlideError::Request(
            "ResponseError: SELECT is not allowed in cluster mode".to_owned(),
        ));
    }
    Box::pin(link.clone().cluster(false))
        .await
        .map(Client::Cluster)
}
