//! Blobs stored with a block map, as JS writes them with `dedup: true`: the blocks a blob's id
//! names hold a list of the blocks that make up the blob, which can be anywhere in the core and
//! repeat. Mirrors JS `lib/block-map.js` and `BlockMapReadStream`.
use std::ops::Range;

use compact_encoding::CompactEncoding;
use futures_lite::Stream;
use hypercore::{replication::Download, Hypercore};

use crate::{read_core_block, Error, GetOptions, Result};

/// The only version there is.
const BLOCK_MAP_VERSION: u64 = 0;
/// The most blocks a map may take, as in JS. Each lists up to 8192 blocks.
const MAX_BLOCK_MAP_LENGTH: u64 = 64;

/// A block of a blob, as listed in its map.
#[derive(Debug, PartialEq)]
struct MappedBlock {
    index: u64,
    byte_length: u64,
}

/// The part of a block that a read wants.
#[derive(Debug, PartialEq)]
struct Chunk {
    index: u64,
    /// The length the map gives for the whole block.
    block_byte_length: u64,
    wanted: Range<u64>,
}

/// Decode one block of a map: the version, the number of entries, then each entry's index and
/// byte length.
fn decode(encoded: &[u8]) -> Result<Vec<MappedBlock>> {
    let truncated = |_| Error::InvalidBlockMap("it is truncated");
    let (version, rest) = u64::decode(encoded).map_err(truncated)?;
    if version != BLOCK_MAP_VERSION {
        return Err(Error::InvalidBlockMap("its version is not supported"));
    }
    let (count, mut rest) = u64::decode(rest).map_err(truncated)?;
    // Not allocated up front, as a peer chose the count.
    let mut blocks = vec![];
    for _ in 0..count {
        let (index, after_index) = u64::decode(rest).map_err(truncated)?;
        let (byte_length, after_length) = u64::decode(after_index).map_err(truncated)?;
        rest = after_length;
        blocks.push(MappedBlock { index, byte_length });
    }
    Ok(blocks)
}

/// The chunks holding the bytes of the blob that `options` selects.
fn chunks_in_range(blocks: &[MappedBlock], options: &GetOptions) -> Result<Vec<Chunk>> {
    let blob_byte_length = blocks
        .iter()
        .try_fold(0u64, |sum, block| sum.checked_add(block.byte_length))
        .ok_or(Error::InvalidBlockMap("its blocks are impossibly long"))?;
    let (start, end) = options.range(blob_byte_length);
    let mut chunks = vec![];
    let mut block_start = 0;
    for &MappedBlock { index, byte_length } in blocks {
        let block_end = block_start + byte_length;
        let (wanted_start, wanted_end) = (start.max(block_start), end.min(block_end));
        if wanted_start < wanted_end {
            chunks.push(Chunk {
                index,
                block_byte_length: byte_length,
                wanted: wanted_start - block_start..wanted_end - block_start,
            });
        }
        block_start = block_end;
    }
    Ok(chunks)
}

/// The blocks that the map in `map_blocks` lists, waiting for the map if it is not stored locally.
pub(crate) async fn mapped_blocks(
    core: &Hypercore,
    map_blocks: Range<u64>,
) -> Result<impl Iterator<Item = Range<u64>>> {
    let blocks = read_block_map(core, map_blocks, &GetOptions::default()).await?;
    Ok(blocks
        .into_iter()
        .map(|MappedBlock { index, .. }| index..index.saturating_add(1)))
}

async fn read_block_map(
    core: &Hypercore,
    map_blocks: Range<u64>,
    options: &GetOptions,
) -> Result<Vec<MappedBlock>> {
    if map_blocks.end - map_blocks.start > MAX_BLOCK_MAP_LENGTH {
        return Err(Error::InvalidBlockMap("it is too large"));
    }
    let _prefetch = options.wait.then(|| core.download(map_blocks.clone()));
    let mut blocks = vec![];
    for index in map_blocks {
        blocks.extend(decode(&read_core_block(core, index, options).await?)?);
    }
    Ok(blocks)
}

/// Stream the blob whose map is in `map_blocks`, one chunk per block of it.
pub(crate) fn read_stream(
    core: &Hypercore,
    map_blocks: Range<u64>,
    options: GetOptions,
) -> impl Stream<Item = Result<Vec<u8>>> + '_ {
    let reader = Reader {
        core,
        options,
        map_blocks: Some(map_blocks),
        chunks: vec![],
        position: 0,
        prefetched_until: 0,
        _prefetch: None,
    };
    futures_lite::stream::unfold(reader, |mut reader| async move {
        let chunk = reader.next_chunk().await;
        if chunk.is_err() {
            reader.position = reader.chunks.len();
        }
        Some((chunk.transpose()?, reader))
    })
}

/// State of the stream [`read_stream`] returns.
struct Reader<'a> {
    core: &'a Hypercore,
    options: GetOptions,
    /// Where the map is, until it has been read into `chunks`.
    map_blocks: Option<Range<u64>>,
    chunks: Vec<Chunk>,
    /// The next of `chunks` to read.
    position: usize,
    /// The first of `chunks` that `_prefetch` does not cover.
    prefetched_until: usize,
    /// Downloads the chunks after the current one whose blocks directly follow it in the core.
    /// Blocks that were written together do, so this is most of them, with one download at a time
    /// however scattered a peer makes its map.
    _prefetch: Option<Download>,
}

impl Reader<'_> {
    async fn next_chunk(&mut self) -> Result<Option<Vec<u8>>> {
        if let Some(map_blocks) = self.map_blocks.take() {
            let blocks = read_block_map(self.core, map_blocks, &self.options).await?;
            self.chunks = chunks_in_range(&blocks, &self.options)?;
        }
        let Some(chunk) = self.chunks.get(self.position) else {
            return Ok(None);
        };
        let mut block = read_core_block(self.core, chunk.index, &self.options).await?;
        if block.len() as u64 != chunk.block_byte_length {
            return Err(Error::InvalidBlockMap(
                "it has the wrong length for a block",
            ));
        }
        block.truncate(chunk.wanted.end as usize);
        block.drain(..chunk.wanted.start as usize);
        if self.options.wait && self.position >= self.prefetched_until {
            self.prefetch_following_blocks();
        }
        self.position += 1;
        Ok(Some(block))
    }

    fn prefetch_following_blocks(&mut self) {
        let chunks = &self.chunks[self.position..];
        let run_length = 1 + chunks
            .windows(2)
            .take_while(|pair| pair[0].index.checked_add(1) == Some(pair[1].index))
            .count();
        self.prefetched_until = self.position + run_length;
        let (first, last) = (chunks[0].index, chunks[run_length - 1].index);
        self._prefetch = (run_length > 1).then(|| self.core.download(first + 1..last + 1));
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::{Hyperblobs, HyperblobsBuilder, PutBlob};
    use futures_lite::StreamExt;
    use hypercore::{HypercoreBuilder, Storage};

    /// JS `blockMap.encode({ blocks })[0]` of 2.13.0, for blocks 3 (4 bytes), 300 (65536) and 3.
    const JS_ENCODED: [u8; 14] = [0, 3, 3, 4, 253, 44, 1, 254, 0, 0, 1, 0, 3, 4];

    fn block(index: u64, byte_length: u64) -> MappedBlock {
        MappedBlock { index, byte_length }
    }

    #[test]
    fn decodes_what_js_encodes() {
        assert_eq!(
            decode(&JS_ENCODED).unwrap(),
            [block(3, 4), block(300, 65536), block(3, 4)]
        );
    }

    #[test]
    fn rejects_maps_it_cannot_decode() {
        for encoded in [&[][..], &[0], &[1, 0], &JS_ENCODED[..13], &[0, 255]] {
            assert!(
                matches!(decode(encoded), Err(Error::InvalidBlockMap(_))),
                "{encoded:?}"
            );
        }
    }

    /// A core holding `abc`, `de`, then a map of `blocks`.
    async fn blobs_with_map(blocks: &[u8]) -> (Hyperblobs, PutBlob) {
        let core = HypercoreBuilder::new(Storage::new_memory().await.unwrap())
            .build()
            .await
            .unwrap();
        let map = [&[0, blocks.len() as u8 / 2], blocks].concat();
        let id = PutBlob {
            byte_offset: 5,
            block_offset: 2,
            block_length: 1,
            byte_length: map.len() as u64,
            block_map: true,
        };
        core.append_batch(&[b"abc".to_vec(), b"de".to_vec(), map])
            .await
            .unwrap();
        (HyperblobsBuilder::default().core(core).build().unwrap(), id)
    }

    #[tokio::test]
    async fn reads_every_range_of_a_blob_with_repeated_blocks() {
        let (blobs, id) = blobs_with_map(&[0, 3, 1, 2, 0, 3]).await;
        let whole = b"abcdeabc";
        for start in 0..10 {
            for length in 0..10 {
                let options = GetOptions {
                    start: Some(start),
                    length: Some(length),
                    ..Default::default()
                };
                let start = (start as usize).min(whole.len());
                let end = (start + length as usize).min(whole.len());
                assert_eq!(blobs.get(&id, &options).await.unwrap(), whole[start..end]);
            }
        }
    }

    /// JS writes no map at all for an empty blob.
    #[tokio::test]
    async fn a_map_of_no_blocks_is_an_empty_blob() {
        let (blobs, mut id) = blobs_with_map(&[]).await;
        assert_eq!(blobs.get(&id, &GetOptions::default()).await.unwrap(), b"");
        id.block_length = 0;
        assert_eq!(blobs.get(&id, &GetOptions::default()).await.unwrap(), b"");
    }

    #[tokio::test]
    async fn a_wrong_block_length_ends_the_stream_with_an_error() {
        let (blobs, id) = blobs_with_map(&[0, 3, 1, 9, 0, 3]).await;
        let options = GetOptions::default();
        let mut stream = std::pin::pin!(blobs.read_stream(&id, &options));
        assert_eq!(stream.next().await.unwrap().unwrap(), b"abc");
        assert!(matches!(
            stream.next().await,
            Some(Err(Error::InvalidBlockMap(_)))
        ));
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn a_map_that_is_too_large_is_not_read() {
        let (blobs, mut id) = blobs_with_map(&[]).await;
        id.block_length = MAX_BLOCK_MAP_LENGTH + 1;
        assert!(matches!(
            blobs.get(&id, &GetOptions::default()).await,
            Err(Error::InvalidBlockMap(_))
        ));
    }
}
