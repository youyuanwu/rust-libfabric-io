use crate::fabric::Fid;
use crate::{Domain, Error, Result};
use libfabric_io_sys::*;
use socket2::SockAddr;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::ptr::null_mut;

/// AV entries live until endpoint retirement. No provider address is accepted
/// from the caller or reused across endpoints.
pub(crate) struct AddressVector {
    pub(crate) raw: Fid<fid_av>,
    ipv4: bool,
    peers: HashMap<SocketAddr, fi_addr_t>,
    sources: HashMap<fi_addr_t, SocketAddr>,
}

impl AddressVector {
    pub(crate) fn open(domain: &Domain, local: SocketAddr) -> Result<Self> {
        let mut attr = fi_av_attr {
            type_: FI_AV_TABLE,
            ..Default::default()
        };
        let raw = unsafe {
            Fid::open("fi_av_open", |out| {
                fi_av_open(domain.resources.raw.ptr(), &mut attr, out, null_mut())
            })?
        };
        Ok(Self {
            raw,
            ipv4: local.is_ipv4(),
            peers: HashMap::new(),
            sources: HashMap::new(),
        })
    }

    pub(crate) fn insert(&mut self, peer: SocketAddr) -> Result<()> {
        if peer.is_ipv4() != self.ipv4 || peer.port() == 0 || peer.ip().is_unspecified() {
            return Err(Error::InvalidArgument(
                "invalid peer address or address family",
            ));
        }
        if self.peers.contains_key(&peer) {
            return Ok(());
        }
        let address = SockAddr::from(peer);
        let mut id = FI_ADDR_NOTAVAIL;
        let count = unsafe {
            fi_av_insert(
                self.raw.ptr(),
                address.as_ptr().cast(),
                1,
                &mut id,
                0,
                null_mut(),
            )
        };
        if count < 0 {
            return Err(Error::fabric("fi_av_insert", -count, 0));
        }
        if count != 1 || id == FI_ADDR_NOTAVAIL {
            return Err(Error::Unexpected("fi_av_insert did not insert the peer"));
        }
        self.peers.insert(peer, id);
        self.sources.insert(id, peer);
        Ok(())
    }

    pub(crate) fn destination(&self, peer: SocketAddr) -> Result<fi_addr_t> {
        self.peers
            .get(&peer)
            .copied()
            .ok_or(Error::InvalidArgument("peer not in address vector"))
    }

    pub(crate) fn source(&self, id: fi_addr_t) -> Option<SocketAddr> {
        self.sources.get(&id).copied()
    }
}
