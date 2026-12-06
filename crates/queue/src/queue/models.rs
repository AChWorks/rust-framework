//! Models on the queue: a model field stored as its key, and the model events that queued
//! listeners take.

use std::collections::{BTreeMap, HashMap, HashSet};

use futures_util::future::BoxFuture;
use serde_json::json;

use super::__queueable::{
    self as queueable, __undecodable, DefaultKind, Field, Fields, Group, ModelField, ModelKind, ModelRows, Pending,
    Stored,
};
use super::{MissingModels, Queueable};
use crate::Result;
use crate::model::{__Models, __query, Changes, Created, Deleted, Model, Updated};

/// A model's identity includes the connection it came from, not only its primary key.
type ModelKey<M> = (Option<String>, <M as Model>::Key);

/// The keys of model `M` that a restore needs, and the rows it read for them. A `required` key
/// belongs to a bare or `Option` field, so its missing row fails the restore. A key only `Vec`
/// fields hold may be missing: those fields leave it out.
struct Rows<M: Model> {
    required: Vec<ModelKey<M>>,
    optional: Vec<ModelKey<M>>,
    found: HashMap<ModelKey<M>, M>,
}

impl<M: Model> Default for Rows<M> {
    fn default() -> Self {
        Self {
            required: Vec::new(),
            optional: Vec::new(),
            found: HashMap::new(),
        }
    }
}

impl<M: Model> Group for Rows<M> {
    fn load(&mut self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let mut groups: BTreeMap<Option<&str>, HashSet<M::Key>> = BTreeMap::new();
            for (connection, key) in self.required.iter().chain(&self.optional) {
                groups.entry(connection.as_deref()).or_default().insert(key.clone());
            }
            for (connection, keys) in groups {
                let mut query = __query::<M>().use_write_connection();
                if let Some(name) = connection {
                    query = query.connection(name);
                }
                let models = query.find_many(keys).await?;
                self.found.extend(
                    models
                        .into_iter()
                        .map(|model| ((connection.map(str::to_owned), M::META.key.get(&model).clone()), model)),
                );
            }

            let missing: Vec<_> = self
                .required
                .iter()
                .filter(|key| !self.found.contains_key(key))
                .collect();
            if missing.is_empty() {
                return Ok(());
            }

            let mut keys: Vec<_> = missing.iter().map(|(_, key)| key.to_string()).collect();
            keys.sort_unstable();
            keys.dedup();
            let mut error: crate::Error = MissingModels::new(M::META.name, keys).into();
            if missing.iter().any(|(connection, _)| connection.is_some()) {
                let mut identities: Vec<_> = missing
                    .iter()
                    .map(|(connection, key)| match connection {
                        Some(name) => format!("connection {name:?}, key {key}"),
                        None => format!("configured/default connection, key {key}"),
                    })
                    .collect();
                identities.sort_unstable();
                identities.dedup();
                error = error.context(format!("missing model identities: {}", identities.join("; ")));
            }
            Err(error)
        })
    }
}

fn key<M: Model>(model: &M, name: &str) -> Result<serde_json::Value> {
    serde_json::to_value(M::META.key.get(model)).map_err(|error| __undecodable(format!("field `{name}`: {error}")))
}

fn parse<T: serde::de::DeserializeOwned>(stored: Option<serde_json::Value>, name: &str) -> Result<T> {
    let stored = stored.ok_or_else(|| __undecodable(format!("missing field `{name}`")))?;

    serde_json::from_value(stored).map_err(|error| __undecodable(format!("field `{name}`: {error}")))
}

/// Record `models` without their relationships, as a queue fake reads them back.
fn record<'a, M: Model>(rows: &mut ModelRows, field: &str, models: impl IntoIterator<Item = &'a M>) -> Result<()> {
    let mut connections = Vec::new();
    let group = rows.group::<Rows<M>>();
    for model in models {
        let origin = model.__connection();
        if origin.is_on_demand() {
            return Err(__undecodable(format!(
                "field `{field}`: `{}` was read from an on-demand database connection with no registered name; register the connection and read the model again, or store the key and load the model in the handler",
                M::META.name
            )));
        }
        let connection = origin.name().or(M::META.connection).map(str::to_owned);
        group.found.insert(
            (connection.clone(), M::META.key.get(model).clone()),
            model.__without_relations(),
        );
        connections.push(connection);
    }
    if connections.iter().any(Option::is_some) {
        rows.connections.insert(field.to_owned(), connections);
    }
    Ok(())
}

impl<T: __Models> ModelField<T> for Field<T> {
    fn store(&self, value: &T, name: &str, rows: &mut ModelRows) -> Result<serde_json::Value> {
        record(rows, name, value.models())?;
        value.store(|model| key(model, name))
    }

    fn collect(&self, stored: Option<serde_json::Value>, name: &str, rows: &mut ModelRows) -> Result<Pending<T>> {
        let stored = match T::OPTIONAL {
            true => Some(stored.unwrap_or_default()),
            false => stored,
        };
        let keys: T::Keys = parse(stored, name)?;
        let keys = T::keys(&keys);
        let connections = match rows.connections.get(name) {
            Some(connections) if connections.len() == keys.len() => connections.clone(),
            Some(_) => {
                return Err(__undecodable(format!(
                    "field `{name}`: model connections do not match its keys"
                )));
            }
            None => vec![None; keys.len()],
        };
        let keys: Vec<_> = connections.into_iter().zip(keys).collect();
        let group = rows.group::<Rows<T::Model>>();
        match T::REQUIRED {
            true => group.required.extend(keys.iter().cloned()),
            false => group.optional.extend(keys.iter().cloned()),
        }

        Ok(Pending::models(move |rows| {
            let found = &rows.loaded::<Rows<T::Model>>().found;
            T::restore(keys.iter().map(|key| found.get(key).cloned()))
        }))
    }
}

impl<M: Model> DefaultKind<Option<M>> for ModelKind {
    fn default_value(self) -> Option<M> {
        None
    }
}

impl<M: Model> DefaultKind<Vec<M>> for ModelKind {
    fn default_value(self) -> Vec<M> {
        Vec::new()
    }
}

/// Stored as `{"model": 42}`, and restored by reading the row again.
impl<M: Model> Queueable for Created<M> {
    fn __store(&self, rows: &mut ModelRows) -> Result<serde_json::Value> {
        record(rows, "model", [&self.model])?;
        Ok(json!({ "model": key(&self.model, "model")? }))
    }

    fn __assemble(stored: serde_json::Value, rows: &ModelRows) -> Result<Self> {
        queueable::__assemble(stored, created::<M>, rows)
    }

    async fn __restore(stored: Stored) -> Result<Self> {
        queueable::__restore(stored, created::<M>).await
    }
}

fn created<M: Model>(stored: serde_json::Value, rows: &mut ModelRows) -> Result<Pending<Created<M>>> {
    let model = Field::<M>::new().collect(Fields::object(stored)?.take("model"), "model", rows)?;

    Ok(model.map(|model| Created { model }))
}

/// Stored as `{"model": 42, "changes": ["email", "updated_at"]}`, with the names of the changed
/// columns but not their values. The worker reads the row again.
impl<M: Model> Queueable for Updated<M> {
    fn __store(&self, rows: &mut ModelRows) -> Result<serde_json::Value> {
        record(rows, "model", [&self.model])?;
        let columns: Vec<_> = self.changes.columns().collect();

        Ok(json!({ "model": key(&self.model, "model")?, "changes": columns }))
    }

    fn __assemble(stored: serde_json::Value, rows: &ModelRows) -> Result<Self> {
        queueable::__assemble(stored, updated::<M>, rows)
    }

    async fn __restore(stored: Stored) -> Result<Self> {
        queueable::__restore(stored, updated::<M>).await
    }
}

fn updated<M: Model>(stored: serde_json::Value, rows: &mut ModelRows) -> Result<Pending<Updated<M>>> {
    let mut fields = Fields::object(stored)?;
    let changes = Changes::columns_only(columns::<M>(parse(fields.take("changes"), "changes")?)?);
    let model = Field::<M>::new().collect(fields.take("model"), "model", rows)?;

    Ok(model.map(|model| Updated { model, changes }))
}

/// The stored names of changed columns, each one of `M`'s columns.
fn columns<M: Model>(stored: Vec<String>) -> Result<Vec<&'static str>> {
    stored
        .into_iter()
        .map(|column| {
            M::META
                .columns
                .iter()
                .find(|field| field.name == column)
                .map(|field| field.name)
                .ok_or_else(|| __undecodable(format!("field `changes`: `{}` has no column `{column}`", M::META.name)))
        })
        .collect()
}

/// A queued listener can't take `Deleted<M>`: the event's row is gone before a worker could read
/// it again.
#[diagnostic::on_unimplemented(
    message = "a queued listener can't take `Deleted<{Self}>`, because the row is gone before a worker could read it",
    label = "`Deleted<{Self}>` can't be stored on the queue",
    note = "listen without `queued`, and dispatch a job with the values the work needs"
)]
pub trait __RowIsGone {}

impl<M: Model + __RowIsGone> Queueable for Deleted<M> {
    fn __store(&self, _: &mut ModelRows) -> Result<serde_json::Value> {
        unreachable!("no model implements `__RowIsGone`")
    }

    fn __assemble(_: serde_json::Value, _: &ModelRows) -> Result<Self> {
        unreachable!("no model implements `__RowIsGone`")
    }

    async fn __restore(_: Stored) -> Result<Self> {
        unreachable!("no model implements `__RowIsGone`")
    }
}
