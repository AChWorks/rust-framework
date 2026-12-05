//! The ways a queued job or event may hold models: one model, an `Option` of one, or a `Vec` of
//! them.
//!
//! The queue stores each model as its key and reads the row again when the job runs. The queue
//! crate builds above the model crate, so it handles the three shapes through [`__Models`].

use serde::de::DeserializeOwned;

use super::Model;
use crate::Result;

/// A field of a queued job or event that holds models of one type.
#[expect(private_bounds, reason = "sealed: only the three shapes below hold models")]
pub trait __Models: Sized + Sealed + 'static {
    /// The type of model the field holds.
    type Model: Model;

    /// The keys of the field's models, in the form the queue stores them.
    type Keys: DeserializeOwned + Send + 'static;

    /// Whether restoring the field fails when a model's row no longer exists. A `Vec` leaves the
    /// missing model out instead.
    const REQUIRED: bool;

    /// Whether a payload without the field restores it as `None`.
    const OPTIONAL: bool;

    /// Returns the models the field holds.
    fn models(&self) -> impl Iterator<Item = &Self::Model>;

    /// Returns the field's stored form, built from the stored form of each model's key.
    ///
    /// # Errors
    ///
    /// Returns the error from `key` when `key` fails for one of the models.
    fn store(&self, key: impl FnMut(&Self::Model) -> Result<serde_json::Value>) -> Result<serde_json::Value>;

    /// Returns the keys whose rows the queue reads to restore the field.
    fn keys(keys: &Self::Keys) -> Vec<<Self::Model as Model>::Key>;

    /// Rebuilds the field from the rows found for its keys, in field order.
    fn restore(models: impl Iterator<Item = Option<Self::Model>>) -> Self;
}

trait Sealed {}

impl<M: Model> Sealed for M {}
impl<M: Model> Sealed for Option<M> {}
impl<M: Model> Sealed for Vec<M> {}

impl<M: Model> __Models for M {
    type Model = M;
    type Keys = M::Key;

    const REQUIRED: bool = true;
    const OPTIONAL: bool = false;

    fn models(&self) -> impl Iterator<Item = &M> {
        std::iter::once(self)
    }

    fn store(&self, mut key: impl FnMut(&M) -> Result<serde_json::Value>) -> Result<serde_json::Value> {
        key(self)
    }

    fn keys(key: &M::Key) -> Vec<M::Key> {
        vec![key.clone()]
    }

    fn restore(mut models: impl Iterator<Item = Option<M>>) -> Self {
        models.next().flatten().expect("the rows hold every required model")
    }
}

impl<M: Model> __Models for Option<M> {
    type Model = M;
    type Keys = Option<M::Key>;

    const REQUIRED: bool = true;
    const OPTIONAL: bool = true;

    fn models(&self) -> impl Iterator<Item = &M> {
        self.iter()
    }

    fn store(&self, mut key: impl FnMut(&M) -> Result<serde_json::Value>) -> Result<serde_json::Value> {
        self.as_ref().map_or(Ok(serde_json::Value::Null), &mut key)
    }

    fn keys(key: &Option<M::Key>) -> Vec<M::Key> {
        key.iter().cloned().collect()
    }

    fn restore(mut models: impl Iterator<Item = Option<M>>) -> Self {
        models
            .next()
            .map(|model| model.expect("the rows hold every required model"))
    }
}

impl<M: Model> __Models for Vec<M> {
    type Model = M;
    type Keys = Vec<M::Key>;

    const REQUIRED: bool = false;
    const OPTIONAL: bool = false;

    fn models(&self) -> impl Iterator<Item = &M> {
        self.iter()
    }

    fn store(&self, key: impl FnMut(&M) -> Result<serde_json::Value>) -> Result<serde_json::Value> {
        self.iter()
            .map(key)
            .collect::<Result<_>>()
            .map(serde_json::Value::Array)
    }

    fn keys(keys: &Vec<M::Key>) -> Vec<M::Key> {
        keys.clone()
    }

    fn restore(models: impl Iterator<Item = Option<M>>) -> Self {
        models.flatten().collect()
    }
}
