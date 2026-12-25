use std::{collections::HashMap, sync::Arc, time::Duration};

use crate::{
    bson::{doc, rawdoc, Bson, Document},
    bson_compat::{deserialize_from_document, serialize_to_document},
    error::{bulk_write::PartialBulkWriteResult, BulkWriteError, ErrorKind},
    options::{BulkWriteOptions, InsertOneModel, UpdateOneModel, WriteModel},
    results::UpdateResult,
    test::{
        get_client_options,
        get_max_bson_object_size,
        get_max_message_size_bytes,
        get_max_write_batch_size,
        log_uncaptured,
        server_version_gte,
        server_version_lt,
        topology_is_sharded,
        topology_is_standalone,
        util::fail_point::{FailPoint, FailPointMode},
        Event,
    },
    Client,
    Namespace,
};

impl PartialBulkWriteResult {
    fn inserted_count(&self) -> i64 {
        match self {
            Self::Summary(summary_result) => summary_result.inserted_count,
            Self::Verbose(verbose_result) => verbose_result.summary.inserted_count,
        }
    }

    fn upserted_count(&self) -> i64 {
        match self {
            Self::Summary(summary_result) => summary_result.upserted_count,
            Self::Verbose(verbose_result) => verbose_result.summary.upserted_count,
        }
    }

    fn update_results(&self) -> Option<&HashMap<usize, UpdateResult>> {
        match self {
            Self::Summary(_) => None,
            Self::Verbose(verbose_result) => Some(&verbose_result.update_results),
        }
    }
}

// CRUD prose test 3
#[tokio::test]
async fn max_write_batch_size_batching() {
    if server_version_lt(8, 0).await {
        log_uncaptured("skipping max_write_batch_size_batching: bulkWrite requires 8.0+");
        return;
    }

    let client = Client::for_test().monitor_events().await;

    let max_write_batch_size = get_max_write_batch_size().await;

    let model = InsertOneModel::builder()
        .namespace(Namespace::new("db", "coll"))
        .document(doc! { "a": "b" })
        .build();
    let models = vec![model; max_write_batch_size + 1];

    let result = client.bulk_write(models).await.unwrap();
    let inserted_count: usize = result.inserted_count.try_into().unwrap();
    assert_eq!(inserted_count, max_write_batch_size + 1);

    let mut command_started_events = client
        .events
        .get_command_started_events(&["bulkWrite"])
        .into_iter();

    let first_event = command_started_events
        .next()
        .expect("no first event observed");
    let first_len = first_event.command.get_array("ops").unwrap().len();
    assert_eq!(first_len, max_write_batch_size);

    let second_event = command_started_events
        .next()
        .expect("no second event observed");
    let second_len = second_event.command.get_array("ops").unwrap().len();
    assert_eq!(second_len, 1);
}

// CRUD prose test 4
#[tokio::test]
async fn max_message_size_bytes_batching() {
    if server_version_lt(8, 0).await {
        log_uncaptured("skipping max_message_size_bytes_batching: bulkWrite requires 8.0+");
        return;
    }

    let client = Client::for_test().monitor_events().await;

    let max_bson_object_size = get_max_bson_object_size().await;
    let max_message_size_bytes = get_max_message_size_bytes().await;

    let document = doc! { "a": "b".repeat(max_bson_object_size - 500) };
    let model = InsertOneModel::builder()
        .namespace(Namespace::new("db", "coll"))
        .document(document)
        .build();
    let num_models = max_message_size_bytes / max_bson_object_size + 1;
    let models = vec![model; num_models];

    let result = client.bulk_write(models).await.unwrap();
    let inserted_count: usize = result.inserted_count.try_into().unwrap();
    assert_eq!(inserted_count, num_models);

    let mut command_started_events = client
        .events
        .get_command_started_events(&["bulkWrite"])
        .into_iter();

    let first_event = command_started_events
        .next()
        .expect("no first event observed");
    let first_len = first_event.command.get_array("ops").unwrap().len();
    assert_eq!(first_len, num_models - 1);

    let second_event = command_started_events
        .next()
        .expect("no second event observed");
    let second_len = second_event.command.get_array("ops").unwrap().len();
    assert_eq!(second_len, 1);
}

// CRUD prose test 5
#[tokio::test(flavor = "multi_thread")]
async fn write_concern_error_batches() {
    if server_version_lt(8, 0).await {
        log_uncaptured("skipping write_concern_error_batches: bulkWrite requires 8.0+");
        return;
    }

    let mut options = get_client_options().await.clone();
    options.retry_writes = Some(false);
    if topology_is_sharded().await {
        options.hosts.drain(1..);
    }
    let client = Client::for_test().options(options).monitor_events().await;

    let max_write_batch_size = get_max_write_batch_size().await;

    let fail_point = FailPoint::fail_command(&["bulkWrite"], FailPointMode::Times(2))
        .write_concern_error(doc! { "code": 91, "errmsg": "Replication is being shut down" });
    let _guard = client.enable_fail_point(fail_point).await.unwrap();

    let models = vec![
        InsertOneModel::builder()
            .namespace(Namespace::new("db", "coll"))
            .document(doc! { "a": "b" })
            .build();
        max_write_batch_size + 1
    ];
    let error = client.bulk_write(models).ordered(false).await.unwrap_err();

    let ErrorKind::BulkWrite(bulk_write_error) = *error.kind else {
        panic!("Expected bulk write error, got {error:?}");
    };

    assert_eq!(bulk_write_error.write_concern_errors.len(), 2);

    let partial_result = bulk_write_error.partial_result.unwrap();
    let inserted_count: usize = partial_result.inserted_count().try_into().unwrap();
    assert_eq!(inserted_count, max_write_batch_size + 1);

    let command_started_events = client.events.get_command_started_events(&["bulkWrite"]);
    assert_eq!(command_started_events.len(), 2);
}

// CRUD prose test 6
#[tokio::test]
async fn write_error_batches() {
    if server_version_lt(8, 0).await {
        log_uncaptured("skipping write_error_batches: bulkWrite requires 8.0+");
        return;
    }

    let mut client = Client::for_test().monitor_events().await;

    let max_write_batch_size = get_max_write_batch_size().await;

    let document = doc! { "_id": 1 };
    let collection = client.database("db").collection("coll");
    collection.drop().await.unwrap();
    collection.insert_one(document.clone()).await.unwrap();

    let models = vec![
        InsertOneModel::builder()
            .namespace(collection.namespace())
            .document(document)
            .build();
        max_write_batch_size + 1
    ];

    let error = client
        .bulk_write(models.clone())
        .ordered(false)
        .await
        .unwrap_err();

    let ErrorKind::BulkWrite(bulk_write_error) = *error.kind else {
        panic!("Expected bulk write error, got {error:?}");
    };

    assert_eq!(
        bulk_write_error.write_errors.len(),
        max_write_batch_size + 1
    );

    let command_started_events = client.events.get_command_started_events(&["bulkWrite"]);
    assert_eq!(command_started_events.len(), 2);

    client.events.clear_cached_events();

    let error = client.bulk_write(models).ordered(true).await.unwrap_err();

    let ErrorKind::BulkWrite(bulk_write_error) = *error.kind else {
        panic!("Expected bulk write error, got {error:?}");
    };

    assert_eq!(bulk_write_error.write_errors.len(), 1);

    let command_started_events = client.events.get_command_started_events(&["bulkWrite"]);
    assert_eq!(command_started_events.len(), 1);
}

#[test]
fn raw_update_matches_typed_bulk_operation() {
    let base = UpdateOneModel::builder()
        .namespace(Namespace::new("db", "collection"))
        .filter(doc! { "_id": 1 })
        .upsert(true)
        .sort(doc! { "rank": 1 });
    let raw = base
        .clone()
        .update(rawdoc! { "$set": { "value": 2 } })
        .build();
    let typed = base.update(doc! { "$set": { "value": 2 } }).build();

    let encode = |model: UpdateOneModel| WriteModel::from(model).get_ops_document(7);
    let (raw, _) = encode(raw).unwrap();
    let (typed, _) = encode(typed).unwrap();
    assert_eq!(raw.as_bytes(), typed.as_bytes());

    for update in [rawdoc! {}, rawdoc! { "value": 2 }] {
        let model = UpdateOneModel::builder()
            .namespace(Namespace::new("db", "collection"))
            .filter(doc! {})
            .update(update)
            .build();
        assert!(matches!(
            *encode(model).unwrap_err().kind,
            ErrorKind::InvalidArgument { .. }
        ));
    }
}

#[tokio::test]
async fn shared_bulk_write_preserves_indices_across_batches() {
    if server_version_lt(8, 0).await {
        log_uncaptured(
            "skipping shared_bulk_write_preserves_indices_across_batches: bulkWrite requires 8.0+",
        );
        return;
    }

    let client = Client::for_test().await;
    let collection = client
        .database("db")
        .collection::<Document>("shared_bulk_write_indices");
    collection.drop().await.unwrap();
    let batch_size = get_max_write_batch_size().await;
    let batch_size_id = i64::try_from(batch_size).unwrap();
    collection
        .insert_many([doc! { "_id": 1_i64 }, doc! { "_id": batch_size_id }])
        .await
        .unwrap();
    let models: Vec<Arc<WriteModel>> = (0..batch_size + 2)
        .map(|index| {
            if index == batch_size {
                return Arc::new(
                    UpdateOneModel::builder()
                        .namespace(collection.namespace())
                        .filter(doc! { "_id": batch_size_id, "missing": true })
                        .update(rawdoc! { "$set": { "updated": true } })
                        .upsert(true)
                        .build()
                        .into(),
                );
            }
            Arc::new(
                InsertOneModel::builder()
                    .namespace(collection.namespace())
                    .document(doc! { "_id": i64::try_from(index).unwrap() })
                    .build()
                    .into(),
            )
        })
        .collect();
    let error = client
        .bulk_write_shared(models)
        .ordered(false)
        .verbose_results()
        .await
        .unwrap_err();
    let ErrorKind::BulkWrite(error) = *error.kind else {
        panic!("expected a bulk write error");
    };
    let mut failed_indices: Vec<_> = error.write_errors.keys().copied().collect();
    failed_indices.sort_unstable();
    assert_eq!(failed_indices, vec![1, batch_size]);
    let Some(PartialBulkWriteResult::Verbose(result)) = error.partial_result else {
        panic!("expected verbose partial results");
    };
    assert_eq!(result.summary.inserted_count, batch_size_id);
    assert_eq!(result.insert_results.len(), batch_size);
    assert_eq!(result.insert_results[&0].inserted_id, Bson::Int64(0));
    assert_eq!(
        result.insert_results[&(batch_size + 1)].inserted_id,
        Bson::Int64(batch_size_id + 1)
    );
}

// CRUD prose test 7
#[tokio::test]
async fn successful_cursor_iteration() {
    if server_version_lt(8, 0).await {
        log_uncaptured("skipping successful_cursor_iteration: bulkWrite requires 8.0+");
        return;
    }

    let client = Client::for_test().monitor_events().await;

    let max_bson_object_size = get_max_bson_object_size().await;

    let collection = client.database("db").collection::<Document>("coll");
    collection.drop().await.unwrap();

    let models = vec![
        UpdateOneModel::builder()
            .namespace(collection.namespace())
            .filter(doc! { "_id": "a".repeat(max_bson_object_size / 2) })
            .update(doc! { "$set": { "x": 1 } })
            .upsert(true)
            .build(),
        UpdateOneModel::builder()
            .namespace(collection.namespace())
            .filter(doc! { "_id": "b".repeat(max_bson_object_size / 2) })
            .update(doc! { "$set": { "x": 1 } })
            .upsert(true)
            .build(),
    ];

    let result = client.bulk_write(models).verbose_results().await.unwrap();
    assert_eq!(result.summary.upserted_count, 2);
    assert_eq!(result.update_results.len(), 2);

    let command_started_events = client.events.get_command_started_events(&["getMore"]);
    assert_eq!(command_started_events.len(), 1);
}

// CRUD prose test 8
#[tokio::test]
async fn cursor_iteration_in_a_transaction() {
    if server_version_lt(8, 0).await || topology_is_standalone().await {
        log_uncaptured(
            "skipping cursor_iteration_in_a_transaction: bulkWrite requires 8.0+, transactions \
             require a non-standalone topology",
        );
        return;
    }

    let client = Client::for_test().monitor_events().await;

    let max_bson_object_size = get_max_bson_object_size().await;

    let collection = client
        .database("db")
        .collection::<Document>("cursor_iteration_in_a_transaction");
    collection.drop().await.unwrap();

    let mut session = client.start_session().await.unwrap();
    session.start_transaction().await.unwrap();

    let models = vec![
        UpdateOneModel::builder()
            .namespace(collection.namespace())
            .filter(doc! { "_id": "a".repeat(max_bson_object_size / 2) })
            .update(doc! { "$set": { "x": 1 } })
            .upsert(true)
            .build(),
        UpdateOneModel::builder()
            .namespace(collection.namespace())
            .filter(doc! { "_id": "b".repeat(max_bson_object_size / 2) })
            .update(doc! { "$set": { "x": 1 } })
            .upsert(true)
            .build(),
    ];

    let result = client
        .bulk_write(models)
        .verbose_results()
        .session(&mut session)
        .await
        .unwrap();
    assert_eq!(result.summary.upserted_count, 2);
    assert_eq!(result.update_results.len(), 2);

    let command_started_events = client.events.get_command_started_events(&["getMore"]);
    assert_eq!(command_started_events.len(), 1);

    session.abort_transaction().await.unwrap();
}

// CRUD prose test 9
#[tokio::test(flavor = "multi_thread")]
async fn failed_cursor_iteration() {
    if server_version_lt(8, 0).await {
        log_uncaptured("skipping failed_cursor_iteration: bulkWrite requires 8.0+");
        return;
    }

    let mut options = get_client_options().await.clone();
    if topology_is_sharded().await {
        options.hosts.drain(1..);
    }
    let client = Client::for_test().options(options).monitor_events().await;
    let mut stream = client.events.stream_all();

    let max_bson_object_size = get_max_bson_object_size().await;

    let fail_point = FailPoint::fail_command(&["getMore"], FailPointMode::Times(1)).error_code(8);
    let _guard = client.enable_fail_point(fail_point).await.unwrap();

    let collection = client
        .database("db")
        .collection::<Document>("failed_cursor_iteration");
    collection.drop().await.unwrap();

    let models = vec![
        UpdateOneModel::builder()
            .namespace(collection.namespace())
            .filter(doc! { "_id": "a".repeat(max_bson_object_size / 2) })
            .update(doc! { "$set": { "x": 1 } })
            .upsert(true)
            .build(),
        UpdateOneModel::builder()
            .namespace(collection.namespace())
            .filter(doc! { "_id": "b".repeat(max_bson_object_size / 2) })
            .update(doc! { "$set": { "x": 1 } })
            .upsert(true)
            .build(),
    ];

    let error = client
        .bulk_write(models)
        .verbose_results()
        .await
        .unwrap_err();

    let Some(ref source) = error.source else {
        panic!("Expected error to contain source");
    };
    assert_eq!(source.code(), Some(8));

    let ErrorKind::BulkWrite(BulkWriteError {
        partial_result: Some(partial_result),
        ..
    }) = *error.kind
    else {
        panic!("Expected bulk write error with partial result, got {error:?}");
    };
    assert_eq!(partial_result.upserted_count(), 2);
    assert_eq!(partial_result.update_results().unwrap().len(), 1);

    let get_more_events = client.events.get_command_started_events(&["getMore"]);
    assert_eq!(get_more_events.len(), 1);

    // killCursors is spawned in the background, so give it some time to be observed
    let kill_cursors_event = stream
        .next_match(Duration::from_millis(250), |event| match event {
            Event::Command(event) if event.command_name() == "killCursors" => true,
            _ => false,
        })
        .await;
    assert!(
        kill_cursors_event.is_some(),
        "did not observe killCursors event"
    );
}

// CRUD prose test 10 not implemented. The driver does not support unacknowledged writes.

// CRUD prose test 11
#[tokio::test]
async fn namespace_batch_splitting() {
    if server_version_lt(8, 0).await {
        log_uncaptured("skipping namespace_batch_splitting: bulkWrite requires 8.0+");
        return;
    }

    let first_namespace = Namespace::new("db", "coll");

    let mut client = Client::for_test().monitor_events().await;

    let max_message_size_bytes = get_max_message_size_bytes().await;
    let max_bson_object_size = get_max_bson_object_size().await;

    let ops_bytes = max_message_size_bytes - 1122;
    let num_models = ops_bytes / max_bson_object_size;

    let model = InsertOneModel::builder()
        .namespace(first_namespace.clone())
        .document(doc! { "a": "b".repeat(max_bson_object_size - 57) })
        .build();
    let mut models = vec![model; num_models];

    let remainder_bytes = ops_bytes % max_bson_object_size;
    if remainder_bytes >= 217 {
        models.push(
            InsertOneModel::builder()
                .namespace(first_namespace.clone())
                .document(doc! { "a": "b".repeat(remainder_bytes - 57) })
                .build(),
        );
    }

    // Case 1: no batch-splitting required

    let mut first_models = models.clone();
    first_models.push(
        InsertOneModel::builder()
            .namespace(first_namespace.clone())
            .document(doc! { "a": "b" })
            .build(),
    );
    let num_models = first_models.len();

    let result = client.bulk_write(first_models).await.unwrap();
    let inserted_count: usize = result.inserted_count.try_into().unwrap();
    assert_eq!(inserted_count, num_models);

    let command_started_events = client.events.get_command_started_events(&["bulkWrite"]);
    assert_eq!(command_started_events.len(), 1);

    let event = &command_started_events[0];

    let ops = event.command.get_array("ops").unwrap();
    assert_eq!(ops.len(), num_models);

    let ns_info = event.command.get_array("nsInfo").unwrap();
    assert_eq!(ns_info.len(), 1);
    let namespace = ns_info[0].as_document().unwrap().get_str("ns").unwrap();
    assert_eq!(namespace, &first_namespace.to_string());

    // Case 2: batch-splitting required

    client.events.clear_cached_events();

    let second_namespace = Namespace::new("db", "c".repeat(200));

    let mut second_models = models.clone();
    second_models.push(
        InsertOneModel::builder()
            .namespace(second_namespace.clone())
            .document(doc! { "a": "b" })
            .build(),
    );
    let num_models = second_models.len();

    let result = client.bulk_write(second_models).await.unwrap();
    let inserted_count: usize = result.inserted_count.try_into().unwrap();
    assert_eq!(inserted_count, num_models);

    let command_started_events = client.events.get_command_started_events(&["bulkWrite"]);
    assert_eq!(command_started_events.len(), 2);

    let first_event = &command_started_events[0];

    let first_ops = first_event.command.get_array("ops").unwrap();
    assert_eq!(first_ops.len(), num_models - 1);

    let first_ns_info = first_event.command.get_array("nsInfo").unwrap();
    assert_eq!(first_ns_info.len(), 1);
    let actual_first_namespace = first_ns_info[0]
        .as_document()
        .unwrap()
        .get_str("ns")
        .unwrap();
    assert_eq!(actual_first_namespace, &first_namespace.to_string());

    let second_event = &command_started_events[1];

    let second_ops = second_event.command.get_array("ops").unwrap();
    assert_eq!(second_ops.len(), 1);

    let second_ns_info = second_event.command.get_array("nsInfo").unwrap();
    assert_eq!(second_ns_info.len(), 1);
    let actual_second_namespace = second_ns_info[0]
        .as_document()
        .unwrap()
        .get_str("ns")
        .unwrap();
    assert_eq!(actual_second_namespace, &second_namespace.to_string());
}

// CRUD prose test 12
#[tokio::test]
async fn too_large_client_error() {
    if server_version_lt(8, 0).await {
        log_uncaptured("skipping too_large_client_error: bulkWrite requires 8.0+");
        return;
    }

    let client = Client::for_test().monitor_events().await;
    let max_message_size_bytes = get_max_message_size_bytes().await;

    // Case 1: document too large
    let model = InsertOneModel::builder()
        .namespace(Namespace::new("db", "coll"))
        .document(doc! { "a": "b".repeat(max_message_size_bytes) })
        .build();

    let error = client.bulk_write(vec![model]).await.unwrap_err();
    assert!(error.is_invalid_argument());

    // Case 2: namespace too large
    let model = InsertOneModel::builder()
        .namespace(Namespace::new("db", "c".repeat(max_message_size_bytes)))
        .document(doc! { "a": "b" })
        .build();

    let error = client.bulk_write(vec![model]).await.unwrap_err();
    assert!(error.is_invalid_argument());
}

#[tokio::test]
async fn unsupported_server_client_error() {
    if server_version_gte(8, 0).await {
        log_uncaptured("skipping unsupported_server_client_error: bulk write supported");
        return;
    }

    let client = Client::for_test().await;
    let error = client
        .bulk_write(vec![InsertOneModel::builder()
            .namespace(Namespace::new("db", "coll"))
            .document(doc! { "a": "b" })
            .build()])
        .await
        .unwrap_err();
    assert!(matches!(*error.kind, ErrorKind::IncompatibleServer { .. }));
}

#[test]
fn bulk_write_max_time_options() {
    for value in [
        Bson::Int32(0),
        Bson::Int32(1500),
        Bson::Int64(i64::from(i32::MAX) + 1),
    ] {
        let options: BulkWriteOptions =
            deserialize_from_document(doc! { "maxTimeMS": value.clone() }).unwrap();
        let serialized = serialize_to_document(&options).unwrap();
        assert_eq!(serialized.get("maxTimeMS"), Some(&value));
    }
    assert!(!serialize_to_document(&BulkWriteOptions::default())
        .unwrap()
        .contains_key("maxTimeMS"));
    for value in [Bson::Int32(-1), Bson::String("1500".into())] {
        assert!(
            deserialize_from_document::<BulkWriteOptions>(doc! { "maxTimeMS": value }).is_err()
        );
    }
}

#[tokio::test]
async fn bulk_write_max_time() {
    if server_version_lt(8, 0).await {
        log_uncaptured("skipping bulk_write_max_time: bulkWrite requires 8.0+");
        return;
    }

    let client = Client::for_test().monitor_events().await;
    let namespace = Namespace::new("bulk_write_max_time", "bulk_write_max_time");
    let model = || {
        InsertOneModel::builder()
            .namespace(namespace.clone())
            .document(doc! { "x": 1 })
            .build()
    };

    let unbounded = client.bulk_write(vec![model()]).await.unwrap();
    assert_eq!(unbounded.inserted_count, 1);
    let bounded = client
        .bulk_write(vec![model()])
        .max_time(Duration::from_millis(1500))
        .await
        .unwrap();
    assert_eq!(bounded.inserted_count, 1);
    let shared = client
        .bulk_write_shared(vec![Arc::new(WriteModel::InsertOne(model()))])
        .max_time(Duration::from_millis(1500))
        .await
        .unwrap();
    assert_eq!(shared.inserted_count, 1);
    client
        .bulk_write(vec![model()])
        .max_time(Duration::MAX)
        .await
        .expect_err("out-of-range maxTimeMS fails before sending a command");

    let events = client.events.get_command_started_events(&["bulkWrite"]);
    assert_eq!(events.len(), 3);
    for (event, expected) in events.iter().zip([None, Some(1500), Some(1500)]) {
        assert_eq!(event.command.get_i32("maxTimeMS").ok(), expected);
        let op = event.command.get_array("ops").unwrap()[0]
            .as_document()
            .unwrap();
        assert!(!op.contains_key("maxTimeMS"));
    }
    client.database("bulk_write_max_time").drop().await.unwrap();
}

#[tokio::test]
async fn bulk_write_max_time_expires_on_server() {
    if server_version_lt(8, 0).await || topology_is_standalone().await {
        log_uncaptured(
            "skipping bulk_write_max_time_expires_on_server: requires 8.0+ and transactions",
        );
        return;
    }

    let client = Client::for_test().await;
    let namespace = Namespace::new("bulk_write_max_time_expires", "expires");
    let coll = client
        .database(&namespace.db)
        .collection::<Document>(&namespace.coll);
    coll.drop().await.unwrap();
    coll.insert_one(doc! { "_id": 1, "x": 0 }).await.unwrap();

    let mut blocker = client.start_session().await.unwrap();
    blocker.start_transaction().await.unwrap();
    coll.update_one(doc! { "_id": 1 }, doc! { "$set": { "held": true } })
        .session(&mut blocker)
        .await
        .unwrap();

    let blocked = UpdateOneModel::builder()
        .namespace(namespace.clone())
        .filter(doc! { "_id": 1 })
        .update(doc! { "$set": { "x": 1 } })
        .build();
    let error = client
        .bulk_write(vec![blocked])
        .max_time(Duration::from_millis(500))
        .await
        .expect_err("a write blocked past maxTimeMS is stopped by the server");
    assert!(
        format!("{error:?}").contains("MaxTimeMSExpired"),
        "unexpected error: {error:?}"
    );

    blocker.abort_transaction().await.unwrap();
    let row = coll.find_one(doc! { "_id": 1 }).await.unwrap().unwrap();
    assert_eq!(row.get_i32("x").unwrap(), 0);
    coll.drop().await.unwrap();
}
