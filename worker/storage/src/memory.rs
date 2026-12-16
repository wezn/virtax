pub mod files;

use std::io;
use std::path::PathBuf;
use std::sync::{Arc, PoisonError, RwLock};

use virtax_host_module::{
    Incoming, MemoryLayerName, NoSuchLayer, Outgoing, OutgoingFailure, Pages, Storage,
};

use crate::engine::{PageSink, PageSource};

pub trait Module: Send + Sync {
    fn outgoing(&self, layer: &MemoryLayerName) -> io::Result<Box<dyn PageSource>>;
    fn incoming(&self, layer: &MemoryLayerName) -> io::Result<Box<dyn PageSink>>;
}

pub struct HostModule {
    device: PathBuf,
}

impl HostModule {
    pub fn at(device: PathBuf) -> Self {
        Self { device }
    }

    fn storage(&self) -> io::Result<Storage> {
        Storage::open_at(&self.device)
    }
}

pub fn module() -> Arc<dyn Module> {
    Arc::new(HostModule::at(PathBuf::from(virtax_host_module::STORAGE)))
}

fn refused(failure: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, failure.to_string())
}

struct Out {
    layer: Outgoing,
    pages: Vec<Pages>,
}

impl PageSource for Out {
    fn pages(&self) -> Vec<Pages> {
        self.pages.clone()
    }

    fn read(&self, from: u64, into: &mut [u8]) -> io::Result<()> {
        self.layer.read(from, into)
    }
}

struct In {
    layer: RwLock<Option<Incoming>>,
}

impl PageSink for In {
    fn write(&self, from: u64, data: &[u8]) -> io::Result<()> {
        match self
            .layer
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            Some(layer) => layer.write(from, data),
            None => Err(io::Error::other("the layer of memory is finished already")),
        }
    }

    fn finish(&self) -> io::Result<()> {
        let taken = self
            .layer
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        match taken {
            Some(layer) => layer.finish(),
            None => Err(io::Error::other("the layer of memory is finished already")),
        }
    }
}

impl Module for HostModule {
    fn outgoing(&self, layer: &MemoryLayerName) -> io::Result<Box<dyn PageSource>> {
        let outgoing = self
            .storage()?
            .outgoing(layer)?
            .map_err(|failure: OutgoingFailure| refused(failure))?;
        let pages = outgoing.pages()?;
        Ok(Box::new(Out {
            layer: outgoing,
            pages,
        }))
    }

    fn incoming(&self, layer: &MemoryLayerName) -> io::Result<Box<dyn PageSink>> {
        let incoming = self
            .storage()?
            .incoming(layer)?
            .map_err(|failure: NoSuchLayer| refused(failure))?;
        Ok(Box::new(In {
            layer: RwLock::new(Some(incoming)),
        }))
    }
}
