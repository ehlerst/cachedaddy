//! The blocking pool: heavy work on it (a rewrite, a document's codings) never waits for a
//! thread of the pool's own, so a pool every thread of which holds such work still finishes it.

use std::sync::Arc;
use std::time::Duration;

use super::{Harness, Setup, coding_named, decoded, document};

/// More cold rewrites and derivations at once than the blocking pool has threads: each runs on
/// one, and reads and writes its spool there too. One that waited for another thread of the
/// pool to read its spool would wait for ever once every thread held one.
#[test]
fn heavy_work_finishes_on_a_full_blocking_pool() {
    const EACH: usize = 4;
    for threads in [1, 2] {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(threads)
            .build()
            .unwrap();
        let done = runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(20), async {
                // Room in the memory cap for every derivation at once.
                let h = Harness::with(Setup {
                    memory: 1 << 30,
                    ..Setup::default()
                })
                .await;
                let paths: Vec<(String, usize)> = (0..EACH)
                    .flat_map(|i| {
                        let len = 20_000 + i;
                        // Rewritten from gzip, and stored as upstream sent it.
                        [
                            (format!("/e/coded/gzip/{len}"), len),
                            (format!("/g/coded/identity/{len}"), len),
                        ]
                    })
                    .collect();
                let h = Arc::new(h);
                let mut fetches = tokio::task::JoinSet::new();
                for (path, len) in paths {
                    let h = Arc::clone(&h);
                    fetches.spawn(async move {
                        let reply = h.get_with(&path, &[("accept-encoding", "zstd")]).await;
                        (reply, path, len)
                    });
                }
                while let Some(fetched) = fetches.join_next().await {
                    let (reply, path, len) = fetched.unwrap();
                    assert_eq!(reply.status, 200, "{path}: {reply:?}");
                    let coding = coding_named(reply.header("content-encoding"));
                    let body = decoded(coding, reply.body.clone().unwrap()).await;
                    let rewritten = String::from_utf8(document(len))
                        .unwrap()
                        .replace("{{BASE}}", "http://cache.test")
                        .into_bytes();
                    assert!(
                        body == rewritten || body == document(len),
                        "{path}: the document"
                    );
                }
                let h = Arc::into_inner(h).unwrap();
                h.fetcher.idle().await;
                (h.metric("cachedaddy_variants_total"), h)
            })
            .await
        });
        let Ok((variants, h)) = done else {
            // Its blocking threads wait for ever: left behind.
            runtime.shutdown_timeout(Duration::from_millis(100));
            panic!("{threads} blocking threads: heavy work never finished");
        };
        // Each document stored plain (a rewrite's) or as upstream sent it, each coding derived.
        assert_eq!(variants, 3 * 2 * EACH as u64, "{threads} blocking threads");
        runtime.block_on(h.stop());
    }
}
