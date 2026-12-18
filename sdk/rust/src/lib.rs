#![doc = include_str!("../README.md")]
#![doc = include_str!("guide.md")]
#![forbid(unsafe_code)]

mod access;
mod certificates;
mod client;
mod cluster;
mod disk;
pub mod error;
mod fs;
mod gateways;
mod hosts;
mod ids;
mod inside;
#[cfg(feature = "serde")]
mod json;
mod license;
mod machine;
mod machines;
mod moving;
mod network;
mod nodes;
mod point;
mod ports;
mod registry;
mod secrets;
mod services;
mod units;
mod usage_reports;
mod wait;
mod wire;
mod words;
mod zones;

pub use access::{
    Access, Begin, CreateKey, Key, ListKeys, Me, Pair, Pairing, Person, Session, UpdateKey, With,
};
pub use certificates::{
    AcmeIssuer, CaIssuer, Certificate, CertificateHandle, CertificateSource, CertificateState,
    Certificates, Challenge, GivenCertificate, IssueCertificate, Issuer, IssuerFound, IssuerList,
    Issuers, ListCertificates, UpdateCertificate,
};
pub use client::{Api, ApiKey, Client, Connecting, InvalidApi, NotASecret, Proof, SessionToken};
pub use cluster::{Applies, Pool, PoolVolumeSeen, Raise, SeenBy, Totals, Version, Waiting};
pub use disk::{
    CopyDisk, CreateDisk, Disk, DiskHandle, DiskState, Disks, FromImage, FromUrl, ImageSays,
    ListDisks, Password, ReadyDisk, UpdateDisk,
};
pub use error::{
    AskedPort, Class, Conflict, Error, Exhausted, Forbidden, Given, Invalid, Limited, Missing,
    RulePart, TargetList, Transport, Unavailable, Unready,
};
pub use fs::{Entry, EntryType, Fs, Read};
pub use gateways::{
    Authorize, CreateGateway, Gateway, GatewayHandle, Gateways, HostKey, ListGateways, SshKey,
    UpdateGateway,
};
pub use hosts::{
    CertificateChoice, CreateHost, Host, HostDns, HostHandle, HostMode, HostTarget, Hosts,
    ListHosts, UpdateHost,
};
pub use ids::{
    AttemptId, CertificateId, ClusterId, CredentialId, DiskId, GatewayId, HostId, IssuerName,
    KeyId, LicenseId, MachineId, NetworkId, NodeName, PairingId, PersonId, PointId, PortId,
    RangeName, SshKeyId, StoreId, ZoneId,
};
pub use inside::{Exec, Line, LineStream, Signal, Terminal, TunnelTo, Typed, Written};
pub use license::{Feature, License, LicenseSeen, Licensed, Licenses, Rejection, Standing, Terms};
pub use machine::{
    Action, Block, CalledOff, Device, Doing, Egress, Ended, EnvValue, Environment, Inside, Kind,
    Machine, Most, Net, Phase, Ports, Protocol, Rule, Run, SecretFile, SecretRef, Shape, Size,
    UsesService, Wanted, WhenItEnds,
};
pub use machines::{
    AddBlock, AddNet, Back, Capture, CreateEfi, CreateFromPoint, CreateOci, Lifecycle,
    ListMachines, MachineHandle, Machines, Move, RemoveDisks, RemoveMachine, Removed, Resize, Stop,
    UpdateMachine,
};
pub use moving::{MoveProgress, MoveStep};
pub use network::{
    CreateNetwork, Evpn, EvpnChange, EvpnSeen, Extern, ExternChange, ExternSeen, ListNetworks,
    Network, NetworkHandle, Networks, Routes, Sessions, UpdateNetwork,
};
pub use nodes::{
    Control, Drain, EndpointSeen, Health, Ingress, Learner, LinkSeen, Member, Membership, Node,
    NodeHandle, Nodes, Overcommit, Placement, Worker,
};
pub use point::{
    ListPoints, Point, PointDisk, PointHandle, PointState, Points, ReadyPoint, UpdatePoint,
};
pub use ports::{
    Allocate, Held, ListPorts, PortHandle, PortProtocol, PublicPort, PublicPorts, Range, RangeUse,
    Ranges, Target, UpdatePort,
};
pub use registry::{
    CreateCredential, CredentialHandle, ListCredentials, RegistryCredential, RegistryCredentials,
    UpdateCredential,
};
pub use secrets::{
    CreateStore, ListStores, Secret, SecretStore, Secrets, StoreHandle, UpdateStore,
};
pub use services::{GuestService, GuestServices, Hook, HostService, HostServices};
pub use units::Bytes;
pub use usage_reports::{
    Because, NodeKind, NodeSize, ReportLicense, Reporting, UsageReport, UsageReports,
};
pub use wait::{Arrival, Arriving, Watch};
pub use words::UnknownWord;
pub use zones::{
    CreateZone, DnsRecord, ListZones, RecordBy, RecordKind, SetRecord, UpdateZone, Zone,
    ZoneHandle, Zones,
};
