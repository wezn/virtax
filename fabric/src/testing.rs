use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::Ipv4Addr;
use std::rc::Rc;

use ipnet::Ipv4Net;

use crate::reconcile::{FarEndpoints, Learned, Table};
use crate::rib::{Hops, Reaching};
use crate::wire::Vni;

/// What the fake learned map's pin is found as at the next look.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Renew {
    #[default]
    Same,
    Other,
    OtherUnreadable,
    OfAnotherShape,
}

#[derive(Clone)]
pub struct Fake<K: Ord + Clone, V: Clone> {
    pub held: Rc<RefCell<BTreeMap<K, V>>>,
    pub refused: Rc<RefCell<BTreeSet<K>>>,
    pub renew: Rc<Cell<Renew>>,
    pub unreadable: Rc<Cell<bool>>,
    /// What was put and taken, in order; fakes given the same log share it.
    pub done: Rc<RefCell<Vec<String>>>,
}

impl<K: Ord + Clone, V: Clone> Default for Fake<K, V> {
    fn default() -> Self {
        Self {
            held: Rc::default(),
            refused: Rc::default(),
            renew: Rc::default(),
            unreadable: Rc::default(),
            done: Rc::default(),
        }
    }
}

impl Table for Fake<Ipv4Net, Hops> {
    fn read(&mut self) -> io::Result<BTreeMap<Ipv4Net, Hops>> {
        Ok(self.held.borrow().clone())
    }
    fn put(&mut self, block: Ipv4Net, hops: &Hops) -> io::Result<()> {
        if self.refused.borrow().contains(&block) {
            return Err(io::Error::other("refused"));
        }
        self.held.borrow_mut().insert(block, hops.clone());
        self.done.borrow_mut().push(format!("route put {block}"));
        Ok(())
    }
    fn take(&mut self, block: Ipv4Net) -> io::Result<()> {
        self.held.borrow_mut().remove(&block);
        self.done.borrow_mut().push(format!("route taken {block}"));
        Ok(())
    }
}

impl Learned for Fake<(Vni, Ipv4Net), BTreeSet<Reaching>> {
    fn read(&mut self) -> io::Result<BTreeMap<(Vni, Ipv4Net), BTreeSet<Reaching>>> {
        if self.unreadable.take() {
            return Err(io::Error::other("cannot be read"));
        }
        Ok(self.held.borrow().clone())
    }
    fn put(&mut self, key: (Vni, Ipv4Net), ways: &BTreeSet<Reaching>) -> io::Result<()> {
        if self.refused.borrow().contains(&key) {
            return Err(io::Error::other("the map is full"));
        }
        self.held.borrow_mut().insert(key, ways.clone());
        Ok(())
    }
    fn take(&mut self, key: (Vni, Ipv4Net)) -> io::Result<()> {
        self.held.borrow_mut().remove(&key);
        Ok(())
    }
    fn renewed(&mut self) -> io::Result<bool> {
        match self.renew.take() {
            Renew::Same => Ok(false),
            Renew::Other => Ok(true),
            Renew::OtherUnreadable => {
                self.unreadable.set(true);
                Ok(true)
            }
            Renew::OfAnotherShape => {
                self.renew.set(Renew::OfAnotherShape);
                Err(io::Error::other("not of this build's shape"))
            }
        }
    }
}

impl FarEndpoints for Fake<Ipv4Addr, ()> {
    fn read(&mut self) -> io::Result<BTreeSet<Ipv4Addr>> {
        if self.unreadable.take() {
            return Err(io::Error::other("cannot be read"));
        }
        Ok(self.held.borrow().keys().copied().collect())
    }
    fn put(&mut self, endpoint: Ipv4Addr) -> io::Result<()> {
        if self.refused.borrow().contains(&endpoint) {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "the map is full",
            ));
        }
        self.held.borrow_mut().insert(endpoint, ());
        self.done.borrow_mut().push(format!("far put {endpoint}"));
        Ok(())
    }
    fn take(&mut self, endpoint: Ipv4Addr) -> io::Result<()> {
        self.held.borrow_mut().remove(&endpoint);
        self.done.borrow_mut().push(format!("far taken {endpoint}"));
        Ok(())
    }
    fn renewed(&mut self) -> io::Result<bool> {
        match self.renew.take() {
            Renew::Same => Ok(false),
            Renew::Other => Ok(true),
            Renew::OtherUnreadable => {
                self.unreadable.set(true);
                Ok(true)
            }
            Renew::OfAnotherShape => {
                self.renew.set(Renew::OfAnotherShape);
                Err(io::Error::other("not of this build's shape"))
            }
        }
    }
}

/// Whether the tests run as root, who may write what is read-only and whose
/// re-executed tests run in a namespace of other rules.
#[must_use]
pub fn as_root() -> bool {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata("/proc/self").is_ok_and(|own| own.uid() == 0)
}
