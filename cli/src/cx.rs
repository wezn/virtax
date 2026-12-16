use virtax::{Client, Proof};
use virtax_client::{Api, Waiting};

use crate::api;
use crate::failure::Failure;
use crate::out::{Out, Status};

pub type Control = virtax_client::Services;

pub struct Cx {
    pub out: Out,
    client: Option<Client>,
    control: Option<Control>,
}

impl Cx {
    pub fn new(out: Out) -> Self {
        Self {
            out,
            client: None,
            control: None,
        }
    }

    /// The SDK's client, which the commands that stand on it use.
    pub async fn client(&mut self) -> Result<&Client, Failure> {
        let client = match self.client.take() {
            Some(client) => client,
            None => {
                #[cfg(unix)]
                if let Some(path) =
                    std::env::var_os("VIRTAX_LOCAL_SOCKET").filter(|s| !s.is_empty())
                {
                    let client = Client::local(&path).await.map_err(|error| {
                        Failure::unavailable(format!(
                            "cannot reach local worker at {} ({error})",
                            std::path::Path::new(&path).display()
                        ))
                    })?;
                    return Ok(self.client.insert(client));
                }
                let name = api::api()?;
                let proof = api::proof(&name)?;
                let client = reach(&name, Some(proof)).await?;
                say_when_waiting(&client, self.out);
                client
            }
        };
        Ok(self.client.insert(client))
    }

    /// The raw services of the same connection, for the commands that do not stand on the SDK yet.
    pub async fn control(&mut self) -> Result<&mut Control, Failure> {
        if self.control.is_none() {
            let services = self.client().await?.services().clone();
            self.control = Some(services);
        }
        self.control
            .as_mut()
            .ok_or_else(|| Failure::unavailable("the control API cannot be reached"))
    }

    pub async fn unproven(&self, api: &Api) -> Result<Control, Failure> {
        let client = reach(api, None).await?;
        say_when_waiting(&client, self.out);
        Ok(client.services().clone())
    }
}

fn say_when_waiting(client: &Client, out: Out) {
    let mut waiting = client.waiting();
    tokio::spawn(async move {
        let mut was = Waiting::default();
        while waiting.changed().await.is_ok() {
            let now = *waiting.borrow_and_update();
            if now.leader && !was.leader {
                out.status(Status::Doing, "Waiting for a leader…");
            }
            if now.api && !was.api {
                out.status(Status::Doing, "Waiting for the API…");
            }
            was = now;
        }
    });
}

async fn reach(api: &Api, proof: Option<Proof>) -> Result<Client, Failure> {
    let reached = match proof {
        Some(proof) => Client::connect(api, proof).await,
        None => Client::signing_in(api).await,
    };
    reached.map_err(|failed| {
        let said = std::error::Error::source(&failed)
            .map_or_else(|| failed.to_string(), ToString::to_string);
        Failure::unavailable(said).detail("api", api.to_string())
    })
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::transport::Server;
    use tonic::{Request, Response, Status};
    use virtax_client::api::access::access_server::{Access, AccessServer};
    use virtax_client::api::access::{MeAnswer, MeRequest, me_answer};
    use virtax_cluster_proto::Person;

    use super::*;
    use crate::failure::Class;
    use crate::json;

    struct Fake;

    #[tonic::async_trait]
    impl Access for Fake {
        async fn me(&self, request: Request<MeRequest>) -> Result<Response<MeAnswer>, Status> {
            let bearer = request
                .metadata()
                .get("authorization")
                .and_then(|value| value.to_str().ok());
            match bearer {
                Some("Bearer k-1") => Ok(Response::new(MeAnswer {
                    person: Some(Person {
                        id: "p-1".into(),
                        email: "a@example.com".into(),
                        name: None,
                    }),
                    with: Some(me_answer::With::Key("k".into())),
                })),
                _ => Err(virtax_program::failure(
                    tonic::Code::PermissionDenied,
                    "the call does not prove who is calling",
                    "virtax.control.access.Unproven",
                    &virtax_client::api::access::Unproven {},
                )),
            }
        }
    }

    #[tokio::test]
    async fn the_proof_reaches_the_api_and_its_failures_come_back_whole() {
        let at = "127.74.0.1";
        let listener = TcpListener::bind((at, virtax_client::api::PORT))
            .await
            .expect("a loopback address");
        tokio::spawn(
            Server::builder()
                .add_service(AccessServer::new(Fake))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        let api: Api = at.parse().expect("an API name");

        let key: virtax::ApiKey = "k-1".parse().expect("a key");
        let mut proven = reach(&api, Some(key.into()))
            .await
            .expect("the API")
            .services()
            .clone();
        let me = proven
            .access
            .me(MeRequest {})
            .await
            .expect("an answer")
            .into_inner();
        assert_eq!(
            json::of(&me, "virtax.control.access.MeAnswer").value(),
            serde_json::json!({"person": {"id": "p-1", "email": "a@example.com"}, "with": "k"})
        );

        let mut unproven = reach(&api, None).await.expect("the API").services().clone();
        let failure = Failure::from(
            unproven
                .access
                .me(MeRequest {})
                .await
                .expect_err("a failure"),
        );
        assert_eq!(failure.class, Class::Forbidden);
        assert_eq!(
            failure.json(),
            serde_json::json!({"failure": "forbidden", "reason": "the call does not prove who is calling"})
        );
    }
}
