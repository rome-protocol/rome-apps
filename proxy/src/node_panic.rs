//! `transport_errors_as_internal`: a handler that runs on the request's own task panics
//! when a state read fails (the program crate `expect`s it), which closes the connection
//! with no reply. With the setting on, a panic caused by a node that gave no answer is
//! answered with the node error instead. Every other panic unwinds as before, and with
//! the setting off nothing is caught.

use {
    crate::error::{node_failed_object, panicked_on_no_answer, transport_errors_as_internal},
    jsonrpsee::{
        server::middleware::rpc::RpcServiceT,
        types::{Id, Request},
        MethodResponse,
    },
    std::{
        future::Future,
        panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
        pin::Pin,
        task::Poll,
    },
};

#[derive(Clone)]
pub struct NodePanicMiddleware<S> {
    pub service: S,
}

impl<'a, S> RpcServiceT<'a> for NodePanicMiddleware<S>
where
    S: RpcServiceT<'a> + Send + Sync + Clone + 'static,
{
    type Future = Pin<Box<dyn Future<Output = MethodResponse> + Send + 'a>>;

    fn call(&self, req: Request<'a>) -> Self::Future {
        let id = req.id.clone().into_owned();
        let service = self.service.clone();
        Box::pin(async move {
            let call = service.call(req);
            if !transport_errors_as_internal() {
                return call.await;
            }
            answer_node_panic(id, call).await
        })
    }
}

/// `call`, with a panic on an unanswered node read turned into its error response.
async fn answer_node_panic(
    id: Id<'static>,
    call: impl Future<Output = MethodResponse> + Send,
) -> MethodResponse {
    let mut call = Box::pin(call);
    let done = std::future::poll_fn(|cx| {
        match catch_unwind(AssertUnwindSafe(|| call.as_mut().poll(cx))) {
            Ok(poll) => poll.map(Ok),
            Err(payload) => Poll::Ready(Err(payload)),
        }
    })
    .await;
    match done {
        Ok(response) => response,
        Err(payload) if panicked_on_no_answer(payload.as_ref()) => {
            MethodResponse::error(id, node_failed_object())
        }
        Err(payload) => resume_unwind(payload),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rome_sdk::rome_evm_client::rome_evm::error::RomeProgramError;
    use solana_client::client_error::{ClientError, ClientErrorKind};

    async fn panics(text: String) -> MethodResponse {
        panic!("{text}")
    }

    /// The panic a failed balance read ends in, as the program crate words it.
    fn read_panic() -> String {
        let error = ClientError::from(ClientErrorKind::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            "refused",
        )));
        format!(
            "error to get balance: {:?}",
            RomeProgramError::RpcClientError(error)
        )
    }

    #[tokio::test]
    async fn a_panic_on_an_unanswered_read_is_answered() {
        let response = answer_node_panic(Id::Number(1), panics(read_panic())).await;
        assert_eq!(response.as_error_code(), Some(-32603));
        assert!(
            !response.as_result().contains("refused"),
            "no cause in the reply"
        );
    }

    #[tokio::test]
    async fn any_other_panic_unwinds_as_before() {
        let call = tokio::spawn(answer_node_panic(
            Id::Number(1),
            panics("Calculation overflow".to_string()),
        ));
        assert!(call.await.expect_err("the panic goes on").is_panic());
    }
}
