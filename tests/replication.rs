//! Reading blobs from a core that replicates from another peer.

use std::time::Duration;

use futures_lite::StreamExt;
use hyperblobs::{GetOptions, Hyperblobs, HyperblobsBuilder, PutOptions};
use hypercore::{
    hypercore_handshake::{
        state_machine::{hc_specific::generate_keypair, SecStream},
        Cipher, CipherTrait,
    },
    HypercoreBuilder, Storage,
};
use tokio_util::compat::TokioAsyncReadCompatExt;
use uint24le_framing::Uint24LELengthPrefixedFraming;

const BLOCK_SIZE: u64 = 4;

/// A pair of connected in-memory encrypted streams.
fn connected_pair() -> (impl CipherTrait + 'static, impl CipherTrait + 'static) {
    let (a_b, b_a) = tokio::io::duplex(64 * 1024);
    let a_b = Uint24LELengthPrefixedFraming::new(a_b.compat());
    let b_a = Uint24LELengthPrefixedFraming::new(b_a.compat());
    let keypair = generate_keypair().unwrap();
    let initiator = Cipher::new(
        Some(Box::new(a_b)),
        SecStream::new_initiator_xx(&[]).unwrap().into(),
    );
    let responder = Cipher::new(
        Some(Box::new(b_a)),
        SecStream::new_responder_xx(&keypair, &[]).unwrap().into(),
    );
    (initiator, responder)
}

/// A writable store and an empty read-only replica of it, replicating with each other.
async fn writer_and_replicating_reader() -> (Hyperblobs, Hyperblobs) {
    let writer_core = HypercoreBuilder::new(Storage::new_memory().await.unwrap())
        .build()
        .await
        .unwrap();
    let reader_core = HypercoreBuilder::new(Storage::new_memory().await.unwrap())
        .key(writer_core.key())
        .build()
        .await
        .unwrap();
    let (writer_stream, reader_stream) = connected_pair();
    let writer = HyperblobsBuilder::default()
        .core(writer_core)
        .block_size(BLOCK_SIZE)
        .build()
        .unwrap();
    let reader = HyperblobsBuilder::default()
        .core(reader_core)
        .build()
        .unwrap();
    // Spawned only because these tests have no loop of their own to poll the replicators from.
    tokio::spawn(writer.core().replicate(writer_stream));
    tokio::spawn(reader.core().replicate(reader_stream));
    (writer, reader)
}

/// Poll until `blobs`' core stores all of `blocks`, or fail after 5 seconds.
async fn wait_until_stored(blobs: &Hyperblobs, blocks: std::ops::Range<u64>) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !blocks.clone().all(|index| blobs.core().has(index)) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        let missing: Vec<u64> = blocks.filter(|&i| !blobs.core().has(i)).collect();
        panic!("blocks {missing:?} were never downloaded")
    });
}

/// A read stream downloads the rest of its range once it has read the first chunk, as JS's
/// `BlobReadStream` does, rather than fetching each block only when it gets to it. It stops at
/// the range's last block, and the blob before the range is not fetched.
#[tokio::test]
async fn read_stream_prefetches_the_rest_of_its_range() {
    let (writer, reader) = writer_and_replicating_reader().await;
    // A blob of 10 blocks at 4 bytes each: bytes 0..40 in blocks 0..10.
    let blob: Vec<u8> = (0u8..40).collect();
    let id = writer.put(&blob, &PutOptions::default()).await.unwrap();
    assert_eq!(id.block_length, 10);

    // Bytes 9..=29 are in blocks 2..=7.
    let opts = GetOptions {
        start: Some(9),
        end: Some(29),
        timeout: Some(Duration::from_secs(5)),
        ..Default::default()
    };
    let mut stream = std::pin::pin!(reader.read_stream(&id, &opts));
    let first_chunk = stream.next().await.unwrap().unwrap();
    assert_eq!(first_chunk, vec![9, 10, 11]);

    wait_until_stored(&reader, 2..8).await;
    // Block 0 was read to learn the block size; block 1 and the blocks past the range were
    // never asked for.
    for index in [1, 8, 9] {
        assert!(!reader.core().has(index), "block {index} was downloaded");
    }

    let mut rest = first_chunk;
    while let Some(chunk) = stream.next().await {
        rest.extend(chunk.unwrap());
    }
    assert_eq!(rest, blob[9..=29]);
}

/// With `wait: false` a read stream reads only local blocks, so it downloads nothing.
#[tokio::test]
async fn read_stream_without_waiting_does_not_prefetch() {
    let (writer, reader) = writer_and_replicating_reader().await;
    let blob: Vec<u8> = (0u8..40).collect();
    let id = writer.put(&blob, &PutOptions::default()).await.unwrap();
    // Block 0 only, so the stream has a first chunk to read without waiting.
    let block_0 = reader
        .core()
        .get_with_options(
            0,
            hypercore::GetOptions::with_timeout(Duration::from_secs(5)),
        )
        .await
        .unwrap();
    assert_eq!(block_0, Some(vec![0, 1, 2, 3]));

    let opts = GetOptions {
        wait: false,
        ..Default::default()
    };
    let mut stream = std::pin::pin!(reader.read_stream(&id, &opts));
    assert_eq!(stream.next().await.unwrap().unwrap(), vec![0, 1, 2, 3]);
    assert!(
        stream.next().await.unwrap().is_err(),
        "block 1 is not local"
    );

    tokio::time::sleep(Duration::from_millis(100)).await;
    let downloaded: Vec<u64> = (0..10).filter(|&i| reader.core().has(i)).collect();
    assert_eq!(downloaded, vec![0]);
}

/// Once it is done every block is stored, and none but those of the blobs asked for.
#[tokio::test]
async fn download_fetches_whole_blobs_and_nothing_else() {
    let (writer, reader) = writer_and_replicating_reader().await;
    let mut ids = vec![];
    for _ in 0..4 {
        // 10 blocks each.
        ids.push(writer.put(&[0; 40], &PutOptions::default()).await.unwrap());
    }

    let download = reader.download([&ids[3], &ids[1]]);
    tokio::time::timeout(Duration::from_secs(5), download)
        .await
        .expect("the download should finish")
        .unwrap();
    for index in 0..40 {
        let is_wanted = (10..20).contains(&index) || index >= 30;
        assert_eq!(reader.core().has(index), is_wanted, "block {index}");
    }
}
