use super::*;
use crate::{powerbox_capnp, sandstorm_http_bridge_capnp as bridge_wire};
use capnp::traits::HasTypeId;
use capnp_rpc::{rpc_twoparty_capnp, twoparty, RpcSystem};
use futures_util::io::AsyncReadExt;
use tokio::net::UnixStream;
use tokio_util::compat::TokioAsyncReadCompatExt;

type Offer = (String, oneshot::Sender<Result<(), String>>);
pub type OfferSender = tokio::sync::mpsc::Sender<Offer>;
pub(super) struct Hooks {
    pub(super) context: AppContext,
}
impl bridge_wire::app_hooks::Server<capnp::text::Owned> for Hooks {
    // getViewInfo deliberately uses the bridge's static viewInfo fallback.
    async fn restore(
        self: Rc<Self>,
        params: bridge_wire::app_hooks::RestoreParams<capnp::text::Owned>,
        mut results: bridge_wire::app_hooks::RestoreResults<capnp::text::Owned>,
    ) -> capnp::Result<()> {
        if params.get()?.get_object_id()?.to_str()? != OBJECT_ID {
            return Err(capnp::Error::failed(
                "Unknown saved conversation capability".into(),
            ));
        }
        results
            .get()
            .get_cap()
            .set_as_capability(provider(self.context.clone()).into_client_hook());
        Ok(())
    }
    async fn drop(
        self: Rc<Self>,
        _: bridge_wire::app_hooks::DropParams<capnp::text::Owned>,
        _: bridge_wire::app_hooks::DropResults<capnp::text::Owned>,
    ) -> capnp::Result<()> {
        Ok(())
    }
}
fn display_info(mut info: powerbox_capnp::powerbox_display_info::Builder<'_>) {
    info.reborrow()
        .init_title()
        .set_default_text(wire::PROVIDER_TITLE);
    info.reborrow()
        .init_verb_phrase()
        .set_default_text(wire::PROVIDER_VERB_PHRASE);
    info.init_description()
        .set_default_text(wire::PROVIDER_DESCRIPTION);
}

pub fn descriptor(mut d: powerbox_capnp::powerbox_descriptor::Builder<'_>) {
    let mut tags = d.reborrow().init_tags(1);
    let mut tag = tags.reborrow().get(0);
    tag.set_id(wire::conversation_provider::Client::TYPE_ID);
    display_info(tag.reborrow().init_display_info());
    codec::profile(tag.init_value().init_as::<wire::profile::Builder>());
}
pub fn start_bridge(context: AppContext) -> OfferSender {
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Offer>(8);
    tokio::task::spawn_local(async move {
        loop {
            let result = serve(context.clone(), &mut rx).await;
            if rx.is_closed() {
                break;
            }
            if let Err(error) = result {
                eprintln!("Conversation bridge disconnected: {error}");
            }
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
    });
    tx
}
async fn serve(
    context: AppContext,
    rx: &mut tokio::sync::mpsc::Receiver<Offer>,
) -> Result<(), String> {
    let stream = UnixStream::connect("/tmp/sandstorm-api")
        .await
        .map_err(|e| e.to_string())?;
    let (reader, writer) = stream.compat().split();
    let network = twoparty::VatNetwork::new(
        reader,
        writer,
        rpc_twoparty_capnp::Side::Client,
        Default::default(),
    );
    let hooks: bridge_wire::app_hooks::Client<capnp::text::Owned> = capnp_rpc::new_client(Hooks {
        context: context.clone(),
    });
    let mut rpc = RpcSystem::new(Box::new(network), Some(hooks.cast_to()));
    let bridge: bridge_wire::sandstorm_http_bridge::Client =
        rpc.bootstrap(rpc_twoparty_capnp::Side::Server);
    // Drive RPC for the entire app lifetime, including saved-capability calls.
    let offers = async {
        while let Some((session, reply)) = rx.recv().await {
            if reply.is_closed() {
                continue;
            }
            let result = fulfill(&bridge, &session, context.clone())
                .await
                .map_err(|e| e.to_string());
            let _ = reply.send(result);
        }
        Ok::<(), String>(())
    };
    tokio::select! {r=rpc=>r.map_err(|e|e.to_string()),r=offers=>r}
}
async fn fulfill(
    bridge: &bridge_wire::sandstorm_http_bridge::Client,
    session: &str,
    context: AppContext,
) -> capnp::Result<()> {
    let mut get = bridge.get_session_context_request();
    get.get().set_id(session);
    let response = get.send().promise.await?;
    let session = response.get()?.get_context()?;
    let mut fulfill = session.fulfill_request_request();
    let mut p = fulfill.get();
    p.reborrow()
        .get_cap()
        .set_as_capability(provider(context).into_client_hook());
    let mut permissions = p.reborrow().init_required_permissions(2);
    permissions.set(0, false);
    permissions.set(1, true);
    descriptor(p.reborrow().init_descriptor());
    display_info(p.init_display_info());
    fulfill.send().promise.await?;
    Ok(())
}
pub async fn offer(sender: &OfferSender, session: String) -> Result<(), String> {
    let (tx, rx) = oneshot::channel();
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        sender
            .send((session, tx))
            .await
            .map_err(|_| "Conversation bridge is unavailable")?;
        rx.await.map_err(|_| "Conversation bridge stopped")?
    })
    .await
    .map_err(|_| "Conversation bridge did not respond".to_string())?
}
