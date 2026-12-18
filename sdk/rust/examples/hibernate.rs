//! Hibernate a machine, take a point of it while it sleeps, and wake it again, saying what happened when a step could
//! not be done.

use std::error::Error;
use std::time::Duration;

use virtax::{Arrival, Client, Error as Failed, Exhausted, Net, Size};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let client = Client::from_env().await?;

    let network = client.networks().create().name("example network").await?;
    let boot = client
        .disks()
        .from_image("docker.io/library/redis:8")
        .await?;
    client.disk(&boot).ready().await?;
    let machine = client
        .machines()
        .create_oci(&boot.id, Size::default())
        .name("sleeper")
        .net(Net::new("main", &network.id))
        .wait()
        .await?
        .machine()
        .clone();
    let sleeper = client.machine(&machine);

    match sleeper.hibernate().wait().await? {
        Arrival::Arrived(_) => println!("{} sleeps, using no worker", machine.id),
        Arrival::CalledOff { why, .. } => println!("it runs on, because {why}"),
        Arrival::Overtaken(now) => println!("someone wanted it {} meanwhile", now.wanted),
    }

    let point = sleeper.capture().name("taken while asleep").await?;
    println!("point {} of {}", point.id, point.of);

    match tokio::time::timeout(Duration::from_secs(300), sleeper.wake().wait()).await? {
        Ok(Arrival::Arrived(now)) => {
            println!("awake on {}", now.on.map(String::from).unwrap_or_default())
        }
        Ok(other) => println!("not woken: {other:?}"),
        Err(Failed::Exhausted(Exhausted::NoRoom { why })) => match why {
            Some(why) => println!("no worker has room for it now: {why}"),
            None => println!("no worker has room for it now"),
        },
        Err(other) => return Err(other.into()),
    }

    sleeper.stop().force().wait().await?;
    sleeper.remove().await?;
    client.point(&point).remove().await?;
    client.disk(&boot).remove().await?;
    client.network(&network).remove().await?;
    Ok(())
}
