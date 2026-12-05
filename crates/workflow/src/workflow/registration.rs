use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, LazyLock};

use crate::queue::__queueable::Stored;
use futures_util::future::BoxFuture;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::{PendingStart, Run};
use crate::queue::Queueable;
use crate::{Error, Result};

/// A durable workflow: a [`Queueable`] struct with a `handle` method that takes a [`&Run`](Run).
///
/// Implement it with [`#[workflow]`](macro@super::workflow) on the struct's `impl` block. The
/// attribute names the workflow, resolves the handler's services, and registers the workflow. The
/// struct's fields are the run's input, which the store keeps from the start of the run until it
/// ends.
pub trait Workflow: Queueable {
    /// The name that the store saves and finds runs under.
    ///
    /// The name defaults to the type's path, so moving or renaming the type orphans runs in
    /// progress unless `#[workflow(name = "..")]` keeps the old name. Names must be unique, and an
    /// application with two workflows of the same name doesn't start.
    const NAME: &'static str;

    /// What `handle` returns, which the store keeps as the run's output.
    type Output: Serialize + DeserializeOwned + Send + 'static;

    /// The queue for the run's jobs, unless the start names another queue.
    ///
    /// Returns `None` by default, which uses the connection's default queue.
    #[must_use]
    fn queue() -> Option<&'static str> {
        None
    }

    /// Run the workflow from the top.
    ///
    /// Each advance of the run calls `handle` again, and the run returns the recorded results of
    /// the steps it already passed.
    fn handle(self, run: &Run) -> impl Future<Output = Result<Self::Output>> + Send;

    /// Clean up after the run has failed for good.
    ///
    /// `self` is a copy of the workflow restored from the run's input.
    fn failed(self, error: &Error) -> impl Future<Output = Result<()>> + Send {
        let _ = error;
        async { Ok(()) }
    }

    /// Start a run of this workflow.
    ///
    /// Await the returned [`PendingStart`] to save the run and queue its first advance.
    #[track_caller]
    fn start(self) -> PendingStart<Self> {
        PendingStart::new(self)
    }
}

/// A return type that a workflow's `handle` method supports: `()` or `laravel::Result<T>`, where
/// `T` serializes.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`{Self}` isn't a workflow's return type",
    label = "return `laravel::Result<T>`, where `T` serializes",
    note = "the run keeps what `handle` returns as its output, so `T` must be `Serialize` and `Deserialize`"
)]
pub trait __WorkflowResult {
    /// The run's output.
    type Output: Serialize + DeserializeOwned + Send + 'static;

    /// Convert the method's return value into a `Result` of the run's output.
    fn into_result(self) -> Result<Self::Output>;
}

impl __WorkflowResult for () {
    type Output = ();

    fn into_result(self) -> Result<()> {
        Ok(())
    }
}

impl<T: Serialize + DeserializeOwned + Send + 'static> __WorkflowResult for Result<T> {
    type Output = T;

    fn into_result(self) -> Result<T> {
        self
    }
}

/// Restore a workflow from its input, then return the future that runs `handle` and encodes its
/// output.
type Advance = fn(Stored, Arc<Run>) -> BoxFuture<'static, Result<BoxFuture<'static, Result<String>>>>;
type Failed = for<'a> fn(Stored, &'a Error) -> BoxFuture<'a, Result<()>>;

/// A workflow type the queue can advance by name, registered by [`#[workflow]`](macro@super::workflow).
#[doc(hidden)]
#[derive(Debug)]
pub struct __Registration {
    name: &'static str,
    type_name: fn() -> &'static str,
    advance: Advance,
    failed: Failed,
}

impl __Registration {
    #[must_use]
    pub const fn new<W: Workflow>() -> Self {
        Self {
            name: W::NAME,
            type_name: std::any::type_name::<W>,
            advance: advance::<W>,
            failed: failed::<W>,
        }
    }

    pub(super) fn find(name: &str) -> Result<&'static Self> {
        registry().get(name).copied().ok_or_else(|| {
            crate::error::fail(format!(
                "no workflow named `{name}` is registered: was it renamed, or removed, after the run started?"
            ))
        })
    }

    pub(super) const fn name(&self) -> &'static str {
        self.name
    }

    pub(crate) fn advance(
        &self,
        input: Stored,
        run: Arc<Run>,
    ) -> BoxFuture<'static, Result<BoxFuture<'static, Result<String>>>> {
        (self.advance)(input, run)
    }

    pub(super) fn failed<'a>(&self, input: Stored, error: &'a Error) -> BoxFuture<'a, Result<()>> {
        (self.failed)(input, error)
    }
}

inventory::collect!(__Registration);

fn advance<W: Workflow>(
    input: Stored,
    run: Arc<Run>,
) -> BoxFuture<'static, Result<BoxFuture<'static, Result<String>>>> {
    Box::pin(async move {
        let workflow = restore::<W>(input).await?;

        Ok(Box::pin(crate::errors::panic::catch(async move {
            let output = workflow.handle(&run).await?;

            Ok(serde_json::to_string(&output)?)
        })) as BoxFuture<'static, Result<String>>)
    })
}

fn failed<'a, W: Workflow>(input: Stored, error: &'a Error) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move { restore::<W>(input).await?.failed(error).await })
}

async fn restore<W: Workflow>(input: Stored) -> Result<W> {
    W::__restore(input)
        .await
        .map_err(|error| crate::queue::restore_error("workflow", W::NAME, error))
}

fn registry() -> &'static HashMap<&'static str, &'static __Registration> {
    static REGISTRY: LazyLock<HashMap<&'static str, &'static __Registration>> = LazyLock::new(|| {
        inventory::iter::<__Registration>
            .into_iter()
            .map(|registration| (registration.name, registration))
            .collect()
    });

    &REGISTRY
}

pub(super) fn check_names() -> Result<(), String> {
    crate::queue::duplicate_names(
        "workflows",
        "#[workflow(name = \"..\")]",
        inventory::iter::<__Registration>
            .into_iter()
            .map(|registration| (registration.name, (registration.type_name)())),
    )
}
