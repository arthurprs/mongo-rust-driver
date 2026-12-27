use serde::Deserialize;

#[cfg(feature = "bson-3")]
use crate::bson_compat::RawDocumentBufExt as _;
use crate::{
    bson::{doc, rawdoc, Document, RawArrayBuf, RawBson, RawDocumentBuf},
    bson_compat::{cstr, CStr},
    bson_util,
    cmap::{Command, RawCommandResponse, StreamDescription},
    error::Result,
    operation::{Base, BaseOperation, OperationImpl, Retryability},
    options::{ClientOptions, UpdateModifications, UpdateOptions, WriteConcern},
    results::UpdateResult,
    Collection,
};

use super::ResponseContext;

#[derive(Clone, Debug)]
pub(crate) enum UpdateOrReplace {
    UpdateModifications(UpdateModifications),
    Replacement(RawDocumentBuf),
}

impl UpdateOrReplace {
    pub(crate) fn append_to_rawdoc(&self, doc: &mut RawDocumentBuf, key: &CStr) -> Result<()> {
        match self {
            Self::UpdateModifications(update_modifications) => match update_modifications {
                UpdateModifications::Document(document) => {
                    let raw = RawDocumentBuf::try_from(document)?;
                    doc.append(key, raw);
                }
                UpdateModifications::RawDocument(document) => {
                    doc.append_ref(key, &**document);
                }
                UpdateModifications::Pipeline(pipeline) => {
                    let raw = bson_util::to_raw_bson_array(pipeline)?;
                    doc.append(key, raw);
                }
            },
            Self::Replacement(replacement_doc) => {
                bson_util::replacement_raw_document_check(replacement_doc)?;
                doc.append_ref(key, replacement_doc);
            }
        }

        Ok(())
    }
}

impl From<UpdateModifications> for UpdateOrReplace {
    fn from(update_modifications: UpdateModifications) -> Self {
        Self::UpdateModifications(update_modifications)
    }
}

#[derive(Debug)]
pub(crate) struct Update {
    target: Collection<Document>,
    filter: Document,
    update: UpdateOrReplace,
    multi: Option<bool>,
    options: Option<UpdateOptions>,
}

impl Update {
    pub(crate) fn with_update(
        target: Collection<Document>,
        filter: Document,
        update: UpdateModifications,
        multi: bool,
        options: Option<UpdateOptions>,
    ) -> Self {
        Self {
            target,
            filter,
            update: update.into(),
            multi: multi.then_some(true),
            options,
        }
    }

    pub(crate) fn with_replace_raw(
        target: Collection<Document>,
        filter: Document,
        update: RawDocumentBuf,
        multi: bool,
        options: Option<UpdateOptions>,
    ) -> Result<Self> {
        Ok(Self {
            target,
            filter,
            update: UpdateOrReplace::Replacement(update),
            multi: multi.then_some(true),
            options,
        })
    }
}

impl BaseOperation for Update {
    type O = UpdateResult;

    const NAME: &'static CStr = cstr!("update");

    fn build(&mut self, _description: &StreamDescription) -> Result<Command> {
        let mut body = rawdoc! {
            Self::NAME: self.target.name(),
        };

        let mut update = rawdoc! {
            "q": RawDocumentBuf::try_from(&self.filter)?,
        };
        self.update.append_to_rawdoc(&mut update, cstr!("u"))?;

        if let Some(ref options) = self.options {
            if let Some(upsert) = options.upsert {
                update.append(cstr!("upsert"), upsert);
            }

            if let Some(ref array_filters) = options.array_filters {
                update.append(
                    cstr!("arrayFilters"),
                    bson_util::to_raw_bson_array(array_filters)?,
                );
            }

            if let Some(ref hint) = options.hint {
                update.append(cstr!("hint"), hint.to_raw_bson()?);
            }

            if let Some(ref collation) = options.collation {
                update.append(
                    cstr!("collation"),
                    crate::bson_compat::serialize_to_raw_document_buf(&collation)?,
                );
            }

            if let Some(bypass_doc_validation) = options.bypass_document_validation {
                body.append(cstr!("bypassDocumentValidation"), bypass_doc_validation);
            }

            if let Some(ref let_vars) = options.let_vars {
                body.append(cstr!("let"), RawDocumentBuf::try_from(let_vars)?);
            }

            if let Some(ref comment) = options.comment {
                body.append(cstr!("comment"), RawBson::try_from(comment.clone())?);
            }

            if let Some(max_time) = options.max_time {
                body.append(
                    cstr!("maxTimeMS"),
                    crate::serde_util::serialize_duration_as_raw_bson_millis(max_time)?,
                );
            }

            if let Some(ref sort) = options.sort {
                update.append(cstr!("sort"), RawDocumentBuf::try_from(sort)?);
            }
        };

        if let Some(multi) = self.multi {
            update.append(cstr!("multi"), multi);
        }

        let mut updates = RawArrayBuf::new();
        updates.push(update);
        body.append(cstr!("updates"), updates);
        body.append(cstr!("ordered"), true); // command monitoring tests expect this (SPEC-1130)

        Ok(Command::from_operation(self, body))
    }

    fn handle_response<'a>(
        &'a self,
        response: &'a RawCommandResponse,
        _context: ResponseContext<'a>,
    ) -> Result<Self::O> {
        response.validate_single_write()?;
        let response: UpdateBody = response.body()?;

        let modified_count = response.n_modified;
        let upserted_id = response
            .upserted
            .as_ref()
            .and_then(|v| v.first())
            .and_then(|doc| doc.get("_id"))
            .cloned();

        let matched_count = if upserted_id.is_some() { 0 } else { response.n };

        Ok(UpdateResult {
            matched_count,
            modified_count,
            upserted_id,
        })
    }

    fn write_concern(&self) -> super::Feature<&WriteConcern> {
        self.options
            .as_ref()
            .and_then(|opts| opts.write_concern.as_ref())
            .into()
    }

    fn retryability(&self, options: &ClientOptions) -> Retryability {
        if self.multi != Some(true) {
            Retryability::write(options)
        } else {
            Retryability::None
        }
    }

    fn is_backpressure_retryable(&self, options: &crate::options::ClientOptions) -> bool {
        options.retry_writes != Some(false)
    }

    fn target(&self) -> super::OperationTarget {
        (&self.target).into()
    }

    #[cfg(feature = "opentelemetry")]
    type Otel = crate::otel::Witness<Self>;
}

impl OperationImpl for Update {
    type Kind = Base;
}

#[cfg(feature = "opentelemetry")]
impl crate::otel::OtelInfoDefaults for Update {}

#[derive(Deserialize)]
pub(crate) struct UpdateBody {
    n: u64,
    #[serde(rename = "nModified")]
    n_modified: u64,
    upserted: Option<Vec<Document>>,
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::{
        bson::{doc, rawdoc, Bson, Document},
        bson_compat::deserialize_from_document,
        cmap::StreamDescription,
        error::ErrorKind,
        operation::{BaseOperation, Update},
        options::{ClientOptions, ReplaceOptions, UpdateModifications, UpdateOptions},
        Client,
    };

    fn test_collection() -> crate::Collection<Document> {
        let client = Client::with_options(ClientOptions::default()).unwrap();
        client.database("test_db").collection("test_coll")
    }

    #[test]
    fn update_options_deserialize_max_time() {
        for (value, expected) in [
            (Bson::Int32(0), Duration::from_millis(0)),
            (Bson::Int32(1500), Duration::from_millis(1500)),
            (
                Bson::Int64(i64::from(i32::MAX) + 1),
                Duration::from_millis(i32::MAX as u64 + 1),
            ),
        ] {
            let update_options: UpdateOptions =
                deserialize_from_document(doc! { "maxTimeMS": value.clone() }).unwrap();
            assert_eq!(update_options.max_time, Some(expected));

            let replace_options: ReplaceOptions =
                deserialize_from_document(doc! { "maxTimeMS": value }).unwrap();
            assert_eq!(replace_options.max_time, Some(expected));
            assert_eq!(
                UpdateOptions::from_replace_options(replace_options).max_time,
                Some(expected)
            );
        }

        let default_update: UpdateOptions = deserialize_from_document(doc! {}).unwrap();
        assert_eq!(default_update.max_time, None);

        let default_replace: ReplaceOptions = deserialize_from_document(doc! {}).unwrap();
        assert_eq!(default_replace.max_time, None);
        assert_eq!(
            UpdateOptions::from_replace_options(default_replace).max_time,
            None
        );

        for invalid in [Bson::Int32(-1), Bson::String("1500".into())] {
            assert!(deserialize_from_document::<UpdateOptions>(
                doc! { "maxTimeMS": invalid.clone() }
            )
            .is_err());
            assert!(
                deserialize_from_document::<ReplaceOptions>(doc! { "maxTimeMS": invalid }).is_err()
            );
        }
    }

    #[tokio::test]
    async fn update_build_sets_max_time_ms() {
        let coll = test_collection();
        let desc = StreamDescription::default();

        // Verify the action builders expose `.max_time(...)` on update_one, update_many, and
        // replace_one.
        let _ = coll
            .update_many(doc! { "_id": 1 }, doc! { "$unset": { "k0": "" } })
            .max_time(Duration::from_millis(1500));
        let _ = coll
            .update_one(doc! { "_id": 1 }, doc! { "$unset": { "k0": "" } })
            .max_time(Duration::from_millis(1500));
        let _ = coll
            .replace_one(doc! { "_id": 1 }, doc! { "x": 1 })
            .max_time(Duration::from_millis(1500));

        let build_update = |options| {
            let mut op = Update::with_update(
                coll.clone(),
                doc! { "_id": 1 },
                UpdateModifications::Document(doc! { "$unset": { "k0": "" } }),
                true,
                options,
            );
            op.build(&desc)
        };

        let assert_no_inner_max_time = |body: &Document| {
            let update_entry = body.get_array("updates").unwrap()[0].as_document().unwrap();
            assert!(!update_entry.contains_key("maxTimeMS"));
        };

        let body = Document::try_from(build_update(None).unwrap().body).unwrap();
        assert!(!body.contains_key("maxTimeMS"));
        assert_no_inner_max_time(&body);

        for (duration, expected) in [
            (Duration::from_millis(0), Bson::Int32(0)),
            (Duration::from_millis(1500), Bson::Int32(1500)),
            (
                Duration::from_millis(i32::MAX as u64 + 1),
                Bson::Int64(i64::from(i32::MAX) + 1),
            ),
        ] {
            let body = Document::try_from(
                build_update(Some(UpdateOptions::builder().max_time(duration).build()))
                    .unwrap()
                    .body,
            )
            .unwrap();
            assert_eq!(body.get("maxTimeMS"), Some(&expected));
            assert_no_inner_max_time(&body);
        }

        let mut replace = Update::with_replace_raw(
            coll.clone(),
            doc! { "_id": 1 },
            rawdoc! { "x": 1 },
            false,
            Some(UpdateOptions::from_replace_options(
                ReplaceOptions::builder()
                    .max_time(Duration::from_millis(1500))
                    .build(),
            )),
        )
        .unwrap();
        let replace_body = Document::try_from(replace.build(&desc).unwrap().body).unwrap();
        assert_eq!(replace_body.get("maxTimeMS"), Some(&Bson::Int32(1500)));
        assert_no_inner_max_time(&replace_body);

        let err = build_update(Some(
            UpdateOptions::builder().max_time(Duration::MAX).build(),
        ))
        .unwrap_err();
        #[cfg(not(feature = "bson-3"))]
        assert!(matches!(*err.kind, ErrorKind::BsonSerialization(_)));
        #[cfg(feature = "bson-3")]
        assert!(matches!(*err.kind, ErrorKind::Bson(_)));
    }
}
