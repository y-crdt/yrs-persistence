use std::path::Path;
use std::sync::Arc;

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use lmdb_rs::core::DbCreate;
use lmdb_rs::Environment;
use yrs_lmdb::store::yrs::encoding::read::{Cursor, Read};
use yrs_lmdb::store::yrs::{uuid_v4, Doc, Text, Transact};

use yrs_kvstore::DocOps;
use yrs_lmdb::LmdbStore;

fn bench(c: &mut Criterion) {
    insert_doc(c);
    updates(c);
}

fn insert_doc(c: &mut Criterion) {
    let doc = Doc::new();
    let opts_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join("editing-trace.bin");
    let ops = read_input(&opts_path.to_string_lossy());
    apply_ops(&doc, ops);

    let clean = Cleaner::new("insert-doc-lmdb");
    let env = init_env(clean.dir());
    let handle = env.create_db("yrs", DbCreate).unwrap();

    c.bench_with_input(
        BenchmarkId::new("insert document", 1),
        &(doc, env, handle),
        |b, (doc, env, handle)| {
            b.iter(|| {
                let name = uuid_v4().to_string();
                let txn = env.new_transaction().unwrap();
                let db = LmdbStore::from(txn.bind(handle));
                db.insert_doc(&name, &doc.transact()).unwrap();
                txn.commit().unwrap();
            });
        },
    );
}

fn updates(c: &mut Criterion) {
    let doc = Doc::new();
    let text = doc.get_or_insert_text("text");

    let opts_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join("editing-trace.bin");
    let ops = read_input(&opts_path.to_string_lossy());

    let clean = Cleaner::new("insert-doc-lmdb");
    let env = Arc::new(init_env(clean.dir()));
    let handle = Arc::new(env.create_db("yrs", DbCreate).unwrap());

    c.bench_with_input(
        BenchmarkId::new("insert document", ops.len()),
        &(doc, text, ops, env, handle),
        |b, (doc, text, ops, env, handle)| {
            b.iter(|| {
                let env = env.clone();
                let handle = handle.clone();
                let name = uuid_v4().to_string();
                let peer = uuid_v4().to_string();
                doc.observe_update_v1(peer, move |_, e| {
                    let db_txn = env.new_transaction().unwrap();
                    let db = LmdbStore::from(db_txn.bind(&handle));
                    db.push_update(&name, &e.update).unwrap();
                    db_txn.commit().unwrap();
                })
                .unwrap();

                for op in ops.iter() {
                    let mut txn = doc.transact_mut();
                    match op {
                        TextOp::Insert(idx, txt) => text.insert(&mut txn, *idx, txt),
                        TextOp::Delete(idx, len) => text.remove_range(&mut txn, *idx, *len),
                    }
                }
            });
        },
    );
}

struct Cleaner(&'static str);

impl Cleaner {
    fn new(dir: &'static str) -> Self {
        Self::cleanup(dir);
        Cleaner(dir)
    }

    fn dir(&self) -> &str {
        self.0
    }

    fn cleanup(dir: &str) {
        if std::fs::remove_dir_all(dir).is_err() {
            // if dir doesn't exists, ignore
        }
    }
}

impl Drop for Cleaner {
    fn drop(&mut self) {
        Self::cleanup(self.dir());
    }
}

fn init_env(dir: &str) -> Environment {
    Environment::new()
        .autocreate_dir(true)
        .map_size(256 * 1024 * 1024)
        .max_dbs(4)
        .open(dir, 0o777)
        .unwrap()
}
#[derive(Clone)]
enum TextOp {
    Insert(u32, String),
    Delete(u32, u32),
}

fn apply_ops(doc: &Doc, ops: Vec<TextOp>) {
    let text = doc.get_or_insert_text("text");
    for op in ops.iter() {
        let mut txn = doc.transact_mut();
        match op {
            TextOp::Insert(idx, txt) => text.insert(&mut txn, *idx, txt),
            TextOp::Delete(idx, len) => text.remove_range(&mut txn, *idx, *len),
        }
    }
}

fn read_input(fpath: &str) -> Vec<TextOp> {
    use std::fs::File;
    use yrs_lmdb::store::yrs::updates::decoder::DecoderV1;

    let mut f = File::open(fpath).unwrap();
    let mut buf = Vec::new();
    std::io::Read::read_to_end(&mut f, &mut buf).unwrap();
    let mut decoder = DecoderV1::new(Cursor::new(buf.as_slice()));
    let len: usize = decoder.read_var().unwrap();
    let mut result = Vec::with_capacity(len);
    for _ in 0..len {
        let op = {
            match decoder.read_var().unwrap() {
                1u32 => {
                    let idx = decoder.read_var().unwrap();
                    let chunk = decoder.read_string().unwrap();
                    TextOp::Insert(idx, chunk.to_string())
                }
                2u32 => {
                    let idx = decoder.read_var().unwrap();
                    let len = decoder.read_var().unwrap();
                    TextOp::Delete(idx, len)
                }
                other => panic!("unrecognized TextOp tag type: {}", other),
            }
        };
        result.push(op);
    }
    result
}

criterion_group! {
    name = benches;
    config = Criterion::default().sample_size(10);
    targets = bench,
}
criterion_main!(benches);
