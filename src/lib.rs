//! Slim embedded JavaScript applications for Claviron consumers.
//!
//! The public surface speaks in application concepts. The `deno_core` bridge
//! is isolated so a full Deno backend can reuse Claviron extensions without
//! exposing engine types to applications.

mod application;
#[cfg(feature = "server")]
pub mod config;
mod engine;
mod error;
pub mod extensions;
#[cfg(feature = "server")]
pub mod routing;
#[cfg(feature = "server")]
mod server;

pub mod backend;
#[cfg(feature = "tasks")]
pub mod task;

pub use application::{
    ApplicationDefinition, ApplicationRequest, ApplicationResponse,
    CoreApplication, RequestBody, ResponseBody, ResponseStream,
};
pub use error::{Error, Result};
pub use extensions::ExtensionContext;
#[cfg(feature = "server")]
pub use routing::build_application_router;
#[cfg(feature = "server")]
pub use server::{
    JsApplicationAdapter, JsApplicationController, JsApplicationService,
    register,
};
#[cfg(feature = "websocket")]
pub use server::{
    JsWebSocketUpgradeHandler, WebSocketLease, header_pairs, serve_websocket,
};

/// The managed JavaScript runtime and the applications `js.yaml` declares.
/// With `edge`, the `js:` route directive goes on the Edge in every process
/// that serves, and an instance without an Edge refuses the feature.
#[cfg(feature = "server")]
pub struct Deno;

#[cfg(feature = "server")]
impl claviron::Feature for Deno {
    fn define(
        deno: &mut claviron::Definition<'_>
    ) -> claviron::registry::Result<()> {
        let state = deno.undeclared();
        #[cfg(feature = "orbit")]
        server::service::register_orbit(state)?;
        if !deno.serves() {
            return Ok(());
        }

        let service = server::service::prepare_runtime(state)?;
        let controller = JsApplicationController::new(
            state,
            std::sync::Arc::clone(&service),
        );
        deno.application_runtime(std::sync::Arc::new(controller))?;
        #[cfg(feature = "orbit")]
        service.register_application_events(state)?;
        deno.component(service)?;
        #[cfg(feature = "edge")]
        deno.route_directive(backend::register)?;
        Ok(())
    }
}
