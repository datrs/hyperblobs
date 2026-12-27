/*!
A peer-to-peer blob store built on a [`Hypercore`]: the Rust implementation of the
[JavaScript `hyperblobs`](https://github.com/holepunchto/hyperblobs), reading and writing the same
layout. Blobs are stored back to back in the core as blocks, and each is found again by the
[`PutBlob`] id its put returns. Replicate the core and peers can read the blobs.

```rust
use hyperblobs::{GetOptions, HyperblobsBuilder, PutOptions};
use hypercore::{HypercoreBuilder, Storage};

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let core = HypercoreBuilder::new(Storage::new_memory().await?).build().await?;
let blobs = HyperblobsBuilder::default().core(core).build()?;

let id = blobs.put(b"hello world", &PutOptions::default()).await?;
assert_eq!(blobs.get(&id, &GetOptions::default()).await?, b"hello world");

// A byte range of it
let range = GetOptions { start: Some(6), length: Some(5), ..Default::default() };
assert_eq!(blobs.get(&id, &range).await?, b"world");
# Ok(())
# }
```

For a blob too large to hold in memory, [`Hyperblobs::put_reader`] stores it from any
[`AsyncRead`] (a file, say) a few blocks at a time, and [`Hyperblobs::read_stream`] reads it back
as a stream.
*/
#![warn(
    missing_debug_implementations,
    missing_docs,
    redundant_lifetimes,
    unsafe_code,
    non_local_definitions
)]

mod block_map;

use std::{ops::Range, time::Duration};

use derive_builder::Builder;
use futures_lite::{AsyncRead, AsyncReadExt, Stream, StreamExt};
use hypercore::{replication::Download, Hypercore, HypercoreError};
use serde::{Deserialize, Serialize};
use tracing::instrument;

const DEFAULT_BLOCK_SIZE: u64 = 64 * 1024;
/// How many blocks [`Hyperblobs::put_reader`] appends to the core at a time: 1 MiB at the default
/// block size, which bounds what a streamed blob holds in memory.
const BLOCKS_PER_APPEND: usize = 16;

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
/// Errors for [`Hyperblobs`].
pub enum Error {
    #[error("Error from hypercore")]
    /// Error from hypercore
    HypercoreError(#[from] HypercoreError),
    /// A block making up the blob is not present locally, and [`GetOptions::wait`] is `false`
    /// so it was not downloaded. The equivalent of JS hyperblobs' `BLOCK_NOT_AVAILABLE`.
    #[error("Block [{0}] of the blob is not available")]
    BlockNotAvailable(u64),
    /// A block was shorter than the range being read requires it to be, so the read could make no
    /// progress. [`Hyperblobs::read_stream`] locates the block holding a range's first byte by
    /// assuming the blob is chunked at a fixed size, which is true of anything [`Hyperblobs::put`]
    /// wrote. This is what a core whose blocks were appended by hand at varying sizes looks like
    /// from the inside.
    #[error("Block [{0}] of the blob is shorter than expected")]
    ShortBlock(u64),
    /// Reading the bytes given to [`Hyperblobs::put_reader`] failed. The blocks appended before the
    /// failure stay in the core, belonging to no blob.
    #[error("could not read the blob being put: {0}")]
    Read(#[source] std::io::Error),
    /// The blob is stored as a list of its blocks, see [`PutBlob::block_map`], which is not one this
    /// can read.
    #[error("the blob's block map is invalid: {0}")]
    InvalidBlockMap(&'static str),
}
type Result<T> = std::result::Result<T, Error>;

/// Options for [`Hyperblobs::put`].
///
/// JS's README also documents `start`, `end` and `length` here, but its `put` never reads them: it
/// consults `opts.blockSize` and then chunks the whole buffer from zero. They are left out rather
/// than invented, and in Rust slicing the input at the call site says the same thing.
#[derive(Debug, Clone, Default, Builder)]
pub struct PutOptions {
    /// Chunk this blob at a different size than the store's own [`Hyperblobs::block_size`], the
    /// equivalent of JS's `opts.blockSize`. A store can hold blobs written at a mix of sizes: a
    /// large block size suits a media enclosure being streamed, a small one suits metadata.
    ///
    /// `Some(0)` is treated as unset, matching JS, where `0` is falsy and falls through to the
    /// store's block size.
    pub block_size: Option<u64>,
    // We omit the `core` option that JS has.
}

/// Options for [`Hyperblobs::get`] and [`Hyperblobs::read_stream`].
///
/// `start`, `length` and `end` select a byte range *within the blob*, and are the equivalent of
/// JS's options of the same names. Leaving all three unset reads the whole blob.
///
/// The range is clamped to the blob, and a range that is empty after clamping reads nothing. JS
/// does not clamp: because one hypercore holds many blobs back to back, an over-long
/// `length`/`end` there reads on into the *next* blob's blocks (and, past the end of the core,
/// never resolves at all). Clamping keeps a read inside the blob it asked for. It is also the
/// only option here, since [`GetBlob`] carries no `byte_offset`/`block_length` with which to
/// describe anything beyond the blob.
#[derive(Debug, Clone, Builder)]
#[builder(default)]
pub struct GetOptions {
    /// Wait for blocks that are not stored locally to be downloaded, the equivalent of JS's
    /// `opts.wait`. A waiting read waits even while no peer is replicating the core yet, for one
    /// to connect, so bound it with [`GetOptions::timeout`] if no connection is guaranteed.
    ///
    /// When `false`, a block that is not stored locally fails the read with
    /// [`Error::BlockNotAvailable`] and nothing is requested from peers.
    ///
    /// Defaults to `true`, as in JS.
    pub wait: bool,
    /// How long to wait for *each* block before failing with
    /// [`hypercore::HypercoreError::Timeout`], the equivalent of JS's
    /// `opts.timeout`. As in JS, it bounds every block read rather than the read as a whole.
    ///
    /// `None` (the default) waits indefinitely. That is what JS's default `timeout: 0` means:
    /// hypercore only arms a timer for a non-zero timeout.
    pub timeout: Option<Duration>,
    /// Relative byte offset within the blob to start reading at. Defaults to `0`.
    pub start: Option<u64>,
    /// Number of bytes to read, counting from `start`. Takes precedence over `end`, matching JS,
    /// where the two are an if/else chain rather than mutually exclusive.
    pub length: Option<u64>,
    /// Relative byte offset within the blob of the last byte to read, **inclusive** (as in JS).
    /// Ignored when `length` is set.
    pub end: Option<u64>,
}

impl Default for GetOptions {
    fn default() -> Self {
        Self {
            wait: true,
            timeout: None,
            start: None,
            length: None,
            end: None,
        }
    }
}

impl GetOptions {
    /// The options for each hypercore block read.
    fn block_options(&self) -> hypercore::GetOptions {
        hypercore::GetOptions {
            wait: Some(self.wait),
            timeout: self.timeout,
        }
    }

    /// Resolve these options against a blob of `byte_length` bytes into the half-open,
    /// blob-relative byte range `start..end` to read, clamped to the blob as described on
    /// [`GetOptions`].
    fn range(&self, byte_length: u64) -> (u64, u64) {
        let start = self.start.unwrap_or(0).min(byte_length);
        let end = match (self.length, self.end) {
            (Some(length), _) => start.saturating_add(length),
            (None, Some(end)) => end.saturating_add(1),
            (None, None) => byte_length,
        };
        (start, end.clamp(start, byte_length))
    }
}

/// Result of [`Hyperblobs::put`] used for fetching data with [`Hyperblobs::get`].
///
/// Serialized as `camelCase` JSON to match the shape JS's `hyperblobs` uses when this id is
/// stored as a value elsewhere (e.g. hyper-rss's `KeyedBlobs`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PutBlob {
    /// Number of bytes before the blob
    pub byte_offset: u64,
    /// starting block of the putted data
    pub block_offset: u64,
    /// length in blocks of the putted data
    pub block_length: u64,
    /// length of put data in bytes
    pub byte_length: u64,
    /// The blocks described here are not the blob but a list of the blocks that make it up, and
    /// [`PutBlob::byte_length`] is that list's length. JS writes these with `dedup: true`, so that
    /// versions of a blob share blocks. They are read like any other blob; puts here never make
    /// them.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub block_map: bool,
}

/// Arguments for getting a blob
#[derive(Debug, Clone)]
pub struct GetBlob {
    /// starting block of the putted data
    pub block_offset: u64,
    /// Number of bytes to get. Not used if there is a block map, which has the blob's length.
    pub byte_length: u64,
    /// How many blocks from `block_offset` on are the blob's block map, see
    /// [`PutBlob::block_map`]. `None` if they are the blob itself.
    pub block_map_length: Option<u64>,
}

impl From<&PutBlob> for GetBlob {
    fn from(
        &PutBlob {
            block_offset,
            block_length,
            byte_length,
            block_map,
            ..
        }: &PutBlob,
    ) -> Self {
        Self {
            block_offset,
            byte_length,
            block_map_length: block_map.then_some(block_length),
        }
    }
}

/// So [`Hyperblobs::get`] and [`Hyperblobs::read_stream`], which take `impl Into<GetBlob>`, accept
/// a `&GetBlob` as well as a `GetBlob` or a `&PutBlob`.
impl From<&GetBlob> for GetBlob {
    fn from(value: &GetBlob) -> Self {
        value.clone()
    }
}

/// A blob store in a [`Hypercore`]. Build one with [`HyperblobsBuilder`], giving it the core.
#[derive(Debug, Builder)]
pub struct Hyperblobs {
    /// The size blobs are chunked into blocks at, unless [`PutOptions::block_size`] says
    /// otherwise. Defaults to 64 KiB.
    #[builder(default = "DEFAULT_BLOCK_SIZE")]
    block_size: u64,
    /// The core the blobs are stored in. To write, it must be writable.
    core: Hypercore,
    /// Held by each put for its duration, so another put's blocks cannot land between a blob's
    /// own. Reads never take it: a blob is only read by its id, which exists once its put is done.
    #[builder(setter(skip), default)]
    write_lock: async_lock::Mutex<()>,
}

impl Hyperblobs {
    /// The [`Hypercore`] the blobs are stored in, the equivalent of JS's `blobs.core`.
    ///
    /// Blobs are stored back to back as plain blocks, so this is how you get at the raw blocks a
    /// blob is made of. It is also how you replicate the store: `blobs.core().replicate(stream)`,
    /// then poll the returned [`Replicator`](hypercore::replication::Replicator).
    ///
    /// Append to it only through the puts here: they wait for each other so each blob's blocks are
    /// contiguous, and a block appended to the core directly could land inside a blob being put.
    pub fn core(&self) -> &Hypercore {
        &self.core
    }

    /// The default size blobs are chunked into blocks at, the equivalent of JS's
    /// `blobs.blockSize`.
    ///
    /// This is a *write* setting only, and [`PutOptions::block_size`] overrides it per blob.
    /// Reading does not consult it: [`Hyperblobs::read_stream`] recovers the size a blob was
    /// written at from the blob itself, so one store reads back blobs written at any block size.
    pub fn block_size(&self) -> u64 {
        self.block_size
    }

    /// Insert a blob into the store, chunked at [`PutOptions::block_size`] or, failing that, the
    /// store's own [`Hyperblobs::block_size`]. [`Hyperblobs::put_reader`] of `blob`.
    #[instrument(skip(blob), fields(blob_len = blob.len()))]
    pub async fn put(&self, blob: &[u8], opts: &PutOptions) -> Result<PutBlob> {
        self.put_reader(blob, opts).await
    }

    /// Insert the blob `reader` yields, read to its end, chunked as [`Hyperblobs::put`] chunks.
    /// Only 16 blocks are held in memory at a time, so a blob of any size can be
    /// stored from a file. The equivalent of JS's `createWriteStream`.
    ///
    /// Puts wait for each other, so each blob's blocks are contiguous; reads do not wait. Every
    /// block but the last is exactly the block size, which [`Hyperblobs::read_stream`] relies on.
    ///
    /// # Errors
    /// [`Error::Read`] if reading fails, and [`Error::HypercoreError`] if appending does. Either
    /// leaves the blocks appended before it in the core, belonging to no blob, so give this a
    /// source that will not fail part way (a complete file rather than a download) where that
    /// matters.
    pub async fn put_reader(
        &self,
        mut reader: impl AsyncRead + Unpin,
        opts: &PutOptions,
    ) -> Result<PutBlob> {
        // As in JS, a `block_size` of zero means "unset" rather than a division by zero.
        let block_size = opts
            .block_size
            .filter(|b| *b > 0)
            .unwrap_or(self.block_size) as usize;
        let _writing = self.write_lock.lock().await;
        let start = self.core.info();
        let mut batch: Vec<Vec<u8>> = Vec::with_capacity(BLOCKS_PER_APPEND);
        loop {
            let block = read_block(&mut reader, block_size)
                .await
                .map_err(Error::Read)?;
            let reached_the_end = block.len() < block_size;
            if !block.is_empty() {
                batch.push(block);
            }
            if batch.len() == BLOCKS_PER_APPEND || (reached_the_end && !batch.is_empty()) {
                self.core.append_batch(&batch).await?;
                batch.clear();
            }
            if reached_the_end {
                break;
            }
        }
        let end = self.core.info();
        Ok(PutBlob {
            byte_offset: start.byte_length,
            block_offset: start.length,
            block_length: end.length - start.length,
            byte_length: end.byte_length - start.byte_length,
            block_map: false,
        })
    }

    /// Get a blob, or the byte range of it selected by `opts`, from the store.
    ///
    /// This is [`Hyperblobs::read_stream`] collected into one buffer, exactly as JS's `get` is
    /// defined in terms of `createReadStream`.
    #[instrument]
    pub async fn get<T: Into<GetBlob> + std::fmt::Debug>(
        &self,
        id: T,
        opts: &GetOptions,
    ) -> Result<Vec<u8>> {
        let mut out = vec![];
        let mut stream = std::pin::pin!(self.read_stream(id, opts));
        while let Some(chunk) = stream.next().await {
            out.extend_from_slice(&chunk?);
        }
        Ok(out)
    }

    /// Stream the requested blob, or the byte range of it selected by `opts`, in order, one chunk
    /// per underlying hypercore block, without materializing the whole blob.
    ///
    /// The equivalent of JS's `createReadStream`, and of hyper-rss's `KeyedBlobs.getRange` when
    /// `opts` carries a range. Intended for serving large blobs (audio/video enclosures)
    /// incrementally.
    ///
    /// The first and last chunks are partial blocks when the range starts or ends mid-block; the
    /// chunks concatenated are the requested bytes and nothing more. A range that is empty after
    /// clamping (see [`GetOptions`]) yields no chunks at all.
    ///
    /// The stream ends after yielding an [`Err`]; it will not retry the failed block.
    ///
    /// The store's own [`Hyperblobs::block_size`] is not consulted: the size a blob was chunked at
    /// is recovered from the blob, so a blob written with [`PutOptions::block_size`], or by a
    /// differently configured store, still reads back correctly.
    pub fn read_stream<T: Into<GetBlob>>(
        &self,
        id: T,
        opts: &GetOptions,
    ) -> impl Stream<Item = Result<Vec<u8>>> + '_ {
        let GetBlob {
            block_offset,
            byte_length,
            block_map_length,
        } = id.into();
        match block_map_length {
            Some(length) => {
                let map_blocks = block_offset..block_offset.saturating_add(length);
                block_map::read_stream(&self.core, map_blocks, opts.clone()).boxed()
            }
            None => self
                .read_contiguous_stream(block_offset, byte_length, opts)
                .boxed(),
        }
    }

    /// Wait until every block of `blobs` is stored locally, fetching those that are not from peers,
    /// so that the blobs can be read without a connection.
    ///
    /// Fetching lasts as long as the returned future, and blocks that arrived before it is dropped
    /// are kept. Like [`Hyperblobs::get`], it waits for a peer that has the blocks, and something
    /// must poll the connection.
    pub async fn download(&self, blobs: impl IntoIterator<Item = &PutBlob>) -> Result<()> {
        let mut blocks = vec![];
        let mut block_maps = vec![];
        for blob in blobs {
            let own_blocks = blob.block_offset..blob.block_offset.saturating_add(blob.block_length);
            if blob.block_map {
                block_maps.push(own_blocks.clone());
            }
            blocks.push(own_blocks);
        }
        // All at once, so that reading a map does not hold up the rest.
        let mut downloads = self.start_downloads(blocks);
        let mut mapped_blocks = vec![];
        for block_map in block_maps {
            mapped_blocks.extend(block_map::mapped_blocks(&self.core, block_map).await?);
        }
        downloads.extend(self.start_downloads(mapped_blocks));
        for download in &downloads {
            download.done().await?;
        }
        Ok(())
    }

    fn start_downloads(&self, blocks: Vec<Range<u64>>) -> Vec<Download> {
        merge_ranges(blocks)
            .into_iter()
            .map(|range| self.core.download(range))
            .collect()
    }

    /// [`Hyperblobs::read_stream`] of a blob whose blocks follow each other from `block_offset`.
    fn read_contiguous_stream(
        &self,
        block_offset: u64,
        byte_length: u64,
        opts: &GetOptions,
    ) -> impl Stream<Item = Result<Vec<u8>>> + '_ {
        let (start, end) = opts.range(byte_length);

        let state = ReadState {
            core: &self.core,
            options: opts.clone(),
            seek: (start > 0).then_some(start),
            index: block_offset,
            offset: 0,
            read: 0,
            len: end - start,
            blob_block_offset: block_offset,
            range_start: start,
            prefetch_wanted: opts.wait,
            _prefetch: None,
        };

        futures_lite::stream::unfold(state, |mut state| async move {
            if state.read >= state.len {
                return None;
            }

            // Locate the block holding the range's first byte. JS does this with `core.seek`,
            // which Rust's `Hypercore` has no equivalent of, so it is done arithmetically
            // instead. A blob is chunked at one fixed size, which makes every block but its last
            // exactly that size -- so the blob's own first block is what says what size it was
            // written at, whatever this store is configured with now. Skipped entirely when the
            // range starts at byte zero, which needs no seek.
            let mut located = None;
            let mut blob_block_size = None;
            if let Some(start) = state.seek.take() {
                let first = match read_core_block(state.core, state.index, &state.options).await {
                    Ok(block) => block,
                    Err(e) => return Some((Err(e), state.done())),
                };
                let block_size = first.len() as u64;
                blob_block_size = Some(block_size);
                if block_size == 0 {
                    let index = state.index;
                    return Some((Err(Error::ShortBlock(index)), state.done()));
                }
                let skip = start / block_size;
                state.index += skip;
                state.offset = start % block_size;
                // The wanted byte is in the block just read, so don't fetch it a second time.
                if skip == 0 {
                    located = Some(first);
                }
            }

            let index = state.index;
            let block = match located {
                Some(block) => block,
                None => match read_core_block(state.core, index, &state.options).await {
                    Ok(block) => block,
                    Err(e) => return Some((Err(e), state.done())),
                },
            };
            if state.prefetch_wanted {
                state.prefetch_wanted = false;
                // Without a seek, this is the blob's first block, which has the blob's size.
                state.prefetch_rest_of_range(blob_block_size.unwrap_or(block.len() as u64));
            }

            let offset = state.offset as usize;
            let remaining = (state.len - state.read) as usize;
            let take = block.len().saturating_sub(offset).min(remaining);
            if take == 0 {
                // Would make no progress, so the loop has to stop rather than spin.
                return Some((Err(Error::ShortBlock(index)), state.done()));
            }

            let chunk = if offset == 0 && take == block.len() {
                block
            } else {
                block[offset..(offset + take)].to_vec()
            };

            state.index += 1;
            state.offset = 0;
            state.read += take as u64;
            Some((Ok(chunk), state))
        })
    }
}

/// The fewest ranges that cover the same blocks as `ranges`. Peers look through every range being
/// downloaded for each block they request, and blobs stored one after the other need only one.
fn merge_ranges(mut ranges: Vec<Range<u64>>) -> Vec<Range<u64>> {
    ranges.retain(|range| !range.is_empty());
    ranges.sort_by_key(|range| range.start);
    let mut merged: Vec<Range<u64>> = vec![];
    for range in ranges {
        match merged.last_mut() {
            Some(last) if range.start <= last.end => last.end = last.end.max(range.end),
            _ => merged.push(range),
        }
    }
    merged
}

/// Cursor threaded through the stream [`Hyperblobs::read_stream`] returns.
struct ReadState<'a> {
    core: &'a Hypercore,
    /// Says how each block read waits.
    options: GetOptions,
    /// Blob-relative offset of the range's first byte, until the block holding it has been
    /// located. `None` once located, and for a range starting at byte zero, which needs no seek.
    /// Locating costs a block read, so it happens on the stream's first poll rather than up front.
    seek: Option<u64>,
    /// Index of the next hypercore block to read.
    index: u64,
    /// Byte offset within that block at which the wanted bytes start.
    offset: u64,
    /// Bytes yielded so far.
    read: u64,
    /// Total bytes to yield.
    len: u64,
    /// The blob's first block.
    blob_block_offset: u64,
    /// Blob-relative offset of the range's first byte.
    range_start: u64,
    /// Whether to download the range's blocks ahead of reading them, from
    /// [`GetOptions::wait`], once the first block read says the blob's block size.
    prefetch_wanted: bool,
    /// Downloads the rest of the range's blocks while the stream reads them one at a time, as
    /// JS's `BlobReadStream` does with `core.download({ start, end, linear: true })`. Dropping
    /// the stream drops this, which cancels the download.
    _prefetch: Option<Download>,
}

impl ReadState<'_> {
    /// Start downloading the blocks after [`ReadState::index`] that the range still needs.
    /// `blob_block_size` is the size the blob was chunked at: the length of its first block.
    fn prefetch_rest_of_range(&mut self, blob_block_size: u64) {
        if blob_block_size == 0 || self.len == 0 {
            return;
        }
        let last_byte = self.range_start + self.len - 1;
        let end_exclusive = self.blob_block_offset + last_byte / blob_block_size + 1;
        let next = self.index + 1;
        if next < end_exclusive {
            self._prefetch = Some(self.core.download(next..end_exclusive));
        }
    }

    /// Mark the range as fully consumed, so the stream terminates on the next poll.
    fn done(mut self) -> Self {
        self.read = self.len;
        self
    }
}

/// Read block `index` of `core`, waiting for it as `options` says. Only a read that does not wait can
/// find nothing, which is [`Error::BlockNotAvailable`].
async fn read_core_block(core: &Hypercore, index: u64, options: &GetOptions) -> Result<Vec<u8>> {
    core.get_with_options(index, options.block_options())
        .await?
        .ok_or(Error::BlockNotAvailable(index))
}

/// Up to `block_size` bytes from `reader`: exactly that many unless it reaches its end first.
async fn read_block(
    reader: &mut (impl AsyncRead + Unpin),
    block_size: usize,
) -> std::io::Result<Vec<u8>> {
    let mut block = vec![0; block_size];
    let mut filled = 0;
    while filled < block_size {
        let read = reader.read(&mut block[filled..]).await?;
        if read == 0 {
            break;
        }
        filled += read;
    }
    block.truncate(filled);
    Ok(block)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hypercore::{HypercoreBuilder, Storage};

    async fn ram_blobs(block_size: u64) -> Hyperblobs {
        let core = HypercoreBuilder::new(Storage::new_memory().await.unwrap())
            .build()
            .await
            .unwrap();
        HyperblobsBuilder::default()
            .block_size(block_size)
            .core(core)
            .build()
            .unwrap()
    }

    #[test]
    fn merges_ranges_that_touch_or_overlap() {
        assert_eq!(
            merge_ranges(vec![8..9, 3..5, 0..2, 5..6, 10..10, 1..3, 3..4]),
            [0..6, 8..9]
        );
        assert_eq!(merge_ranges(vec![]), []);
    }

    #[tokio::test]
    async fn it_works() -> Result<()> {
        let blobs = ram_blobs(2).await;
        let data = b"Hello, world!";
        let id = blobs.put(data, &Default::default()).await?;
        assert_eq!(id.byte_offset, 0);
        assert_eq!(id.block_offset, 0);
        assert_eq!(id.block_length, data.len().div_ceil(2) as u64);
        assert_eq!(id.byte_length, data.len() as u64);

        let res = blobs.get(&id, &Default::default()).await?;
        assert_eq!(res, data);

        let res = blobs
            .get(
                &GetBlob {
                    block_offset: 0,
                    byte_length: 5,
                    block_map_length: None,
                },
                &Default::default(),
            )
            .await?;
        assert_eq!(res, b"Hello");

        let data2 = b"More data!!!!?";
        let id2 = blobs.put(data2, &Default::default()).await?;
        assert_eq!(id2.byte_offset, id.byte_length);
        assert_eq!(id2.block_offset, id.block_length);
        assert_eq!(id2.block_length, data2.len().div_ceil(2) as u64);
        dbg!(id2.block_length);
        assert_eq!(id2.byte_length, data2.len() as u64);
        dbg!(&id2);
        let res = blobs.get(&id2, &Default::default()).await?;
        println!("{}", String::from_utf8_lossy(&res));
        assert_eq!(res, data2);

        Ok(())
    }

    #[tokio::test]
    async fn remainders() -> Result<()> {
        let blobs = ram_blobs(3).await;

        let data = b"abcefg";
        let id = blobs.put(data, &Default::default()).await?;
        let res = blobs.get(&id, &Default::default()).await?;
        assert_eq!(res, data);

        let data = b"abcef";
        let id = blobs.put(data, &Default::default()).await?;
        let res = blobs.get(&id, &Default::default()).await?;
        assert_eq!(res, data);

        let data = b"abce";
        let id = blobs.put(data, &Default::default()).await?;
        let res = blobs.get(&id, &Default::default()).await?;
        assert_eq!(res, data);
        Ok(())
    }

    /// Collect a [`Hyperblobs::read_stream`] into its chunks, so tests can assert on the chunk
    /// boundaries and not just the concatenated bytes.
    async fn chunks(blobs: &Hyperblobs, id: &PutBlob, opts: &GetOptions) -> Result<Vec<Vec<u8>>> {
        let mut stream = std::pin::pin!(blobs.read_stream(id, opts));
        let mut out = vec![];
        while let Some(chunk) = stream.next().await {
            out.push(chunk?);
        }
        Ok(out)
    }

    fn opts(start: Option<u64>, length: Option<u64>, end: Option<u64>) -> GetOptions {
        GetOptions {
            start,
            length,
            end,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn read_stream_yields_one_chunk_per_block() -> Result<()> {
        let blobs = ram_blobs(4).await;
        let data = b"abcdefghij"; // 4 + 4 + 2
        let id = blobs.put(data, &Default::default()).await?;

        let got = chunks(&blobs, &id, &Default::default()).await?;
        assert_eq!(
            got,
            vec![b"abcd".to_vec(), b"efgh".to_vec(), b"ij".to_vec()]
        );
        Ok(())
    }

    /// The Rust port of JS's "can seek to start/length within one blob, multiple blocks":
    /// blockSize 10, a 20 byte blob, `{start: 8, length: 4}` reads across the block boundary.
    #[tokio::test]
    async fn read_stream_range_across_block_boundary() -> Result<()> {
        let blobs = ram_blobs(10).await;
        let mut data = vec![b'a'; 10];
        data.extend([b'b'; 10]);
        let id = blobs.put(&data, &Default::default()).await?;

        let o = opts(Some(8), Some(4), None);
        // Split at the block boundary: the tail of block 0, then the head of block 1.
        assert_eq!(
            chunks(&blobs, &id, &o).await?,
            vec![b"aa".to_vec(), b"bb".to_vec()]
        );
        assert_eq!(blobs.get(&id, &o).await?, b"aabb");
        Ok(())
    }

    /// Same, but with an earlier blob in the core first, so `block_offset` is non-zero. Mirrors
    /// JS's "...multiple blocks, multiple blobs" test.
    #[tokio::test]
    async fn read_stream_range_with_preceding_blob() -> Result<()> {
        let blobs = ram_blobs(10).await;
        blobs.put(&[b'z'; 50], &Default::default()).await?;

        let mut data = vec![b'a'; 10];
        data.extend([b'b'; 10]);
        let id = blobs.put(&data, &Default::default()).await?;
        assert_eq!(id.block_offset, 5);

        let got = blobs.get(&id, &opts(Some(8), Some(4), None)).await?;
        assert_eq!(got, b"aabb");
        Ok(())
    }

    #[tokio::test]
    async fn read_stream_inclusive_end_and_length_precedence() -> Result<()> {
        let blobs = ram_blobs(64).await;
        let data = b"abcdefghij";
        let id = blobs.put(data, &Default::default()).await?;

        // `end` is inclusive, as in JS.
        assert_eq!(blobs.get(&id, &opts(Some(2), None, Some(4))).await?, b"cde");
        // `start` alone runs to the end of the blob.
        assert_eq!(blobs.get(&id, &opts(Some(7), None, None)).await?, b"hij");
        // `length` wins over `end` rather than conflicting with it.
        assert_eq!(
            blobs.get(&id, &opts(Some(0), Some(3), Some(9))).await?,
            b"abc"
        );
        Ok(())
    }

    /// Over-long and degenerate ranges clamp to the blob instead of reading into the next blob,
    /// which is what JS does. Verified against JS: with two 20 byte blobs at blockSize 10,
    /// `get(idA, {start: 0, length: 30})` there returns 20 bytes of `a` plus 10 bytes of `b`.
    #[tokio::test]
    async fn read_stream_clamps_to_the_blob() -> Result<()> {
        let blobs = ram_blobs(10).await;
        let id_a = blobs.put(&[b'a'; 20], &Default::default()).await?;
        blobs.put(&[b'b'; 20], &Default::default()).await?;

        for o in [
            opts(Some(0), Some(30), None),
            opts(Some(0), None, Some(29)),
            opts(None, Some(u64::MAX), None),
            opts(None, None, Some(u64::MAX)),
        ] {
            let got = blobs.get(&id_a, &o).await?;
            assert_eq!(
                got,
                vec![b'a'; 20],
                "over-long range escaped the blob: {o:?}"
            );
        }

        // Empty and inverted ranges yield nothing rather than erroring or overrunning.
        for o in [
            opts(Some(5), Some(0), None),
            opts(Some(20), None, None),
            opts(Some(100), None, None),
            opts(Some(10), None, Some(3)),
        ] {
            assert!(
                chunks(&blobs, &id_a, &o).await?.is_empty(),
                "expected no chunks for {o:?}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn read_stream_reports_a_missing_block_and_stops() -> Result<()> {
        let blobs = ram_blobs(4).await;
        let id = blobs.put(b"abcdefgh", &Default::default()).await?;

        // Point past everything the core holds, so the blocks cannot be read.
        let missing = GetBlob {
            block_offset: id.block_offset + 100,
            byte_length: 8,
            block_map_length: None,
        };
        let local_only = GetOptions {
            wait: false,
            ..Default::default()
        };
        let mut stream = std::pin::pin!(blobs.read_stream(&missing, &local_only));

        let first = stream.next().await.expect("a chunk is yielded");
        assert!(
            matches!(first, Err(Error::BlockNotAvailable(index)) if index == 100),
            "expected BlockNotAvailable, got {first:?}"
        );
        // The error terminates the stream rather than retrying the same block forever.
        assert!(stream.next().await.is_none());

        // A range starting past byte zero has to read the blob's first block in order to seek, so
        // it reports that block missing rather than the one it was aiming for.
        let local_only_from_byte_5 = GetOptions {
            wait: false,
            ..opts(Some(5), None, None)
        };
        let res = blobs.get(&missing, &local_only_from_byte_5).await;
        assert!(
            matches!(res, Err(Error::BlockNotAvailable(100))),
            "expected BlockNotAvailable(100), got {res:?}"
        );
        Ok(())
    }

    /// By default a read waits for a missing block, as in JS, so `timeout` is what bounds it.
    #[tokio::test]
    async fn read_of_a_missing_block_waits_until_timeout() -> Result<()> {
        let blobs = ram_blobs(4).await;
        let id = blobs.put(b"abcdefgh", &Default::default()).await?;
        let missing = GetBlob {
            block_offset: id.block_offset + 100,
            byte_length: 8,
            block_map_length: None,
        };
        let with_timeout = GetOptions {
            timeout: Some(Duration::from_millis(50)),
            ..Default::default()
        };
        let res = tokio::time::timeout(Duration::from_secs(5), blobs.get(&missing, &with_timeout))
            .await
            .expect("GetOptions::timeout did not fire");
        assert!(
            matches!(
                res,
                Err(Error::HypercoreError(HypercoreError::Timeout { .. }))
            ),
            "expected a hypercore Timeout, got {res:?}"
        );
        Ok(())
    }

    /// A waiting read resolves once the missing block is appended.
    #[tokio::test]
    async fn read_waits_for_a_block_appended_later() -> Result<()> {
        let blobs = ram_blobs(4).await;
        let id = blobs.put(b"abcd", &Default::default()).await?;
        let next = GetBlob {
            block_offset: id.block_offset + 1,
            byte_length: 4,
            block_map_length: None,
        };
        let append_later = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            blobs.put(b"efgh", &Default::default()).await.unwrap();
        };
        let wait_for_it = GetOptions::default();
        let read = tokio::time::timeout(Duration::from_secs(5), blobs.get(&next, &wait_for_it));
        let (res, ()) = tokio::join!(read, append_later);
        assert_eq!(res.expect("timed out")?, b"efgh");
        Ok(())
    }

    /// A range read must not depend on the *reader's* `block_size`, only on the size the blob was
    /// actually written at. Both directions of mismatch used to error; now they read.
    #[tokio::test]
    async fn read_stream_ignores_the_readers_block_size() -> Result<()> {
        for (written_at, read_as) in [(8, 4), (4, 10), (3, 64), (64, 3)] {
            let writer = ram_blobs(written_at).await;
            let id = writer.put(b"abcdefgh", &Default::default()).await?;
            let reader = HyperblobsBuilder::default()
                .block_size(read_as)
                .core(writer.core)
                .build()
                .unwrap();

            let ctx = format!("written at {written_at}, read by a store set to {read_as}");
            assert_eq!(
                reader.get(&id, &Default::default()).await?,
                b"abcdefgh",
                "{ctx}"
            );
            assert_eq!(
                reader.get(&id, &opts(Some(4), None, None)).await?,
                b"efgh",
                "{ctx}"
            );
            assert_eq!(
                reader.get(&id, &opts(Some(5), None, None)).await?,
                b"fgh",
                "{ctx}"
            );
            assert_eq!(
                reader.get(&id, &opts(Some(1), Some(6), None)).await?,
                b"bcdefg",
                "{ctx}"
            );
        }
        Ok(())
    }

    /// The same store can hold blobs chunked at different sizes, and reads back each one at the
    /// size it was written at. This is JS's per-put `blockSize`.
    /// Yields its bytes a few at a time, each read returning `Pending` first, as a slow file or
    /// socket would; fails with `fail_after` bytes read, if set.
    struct TrickleReader {
        bytes: Vec<u8>,
        at: usize,
        bytes_per_read: usize,
        ready: bool,
        fail_after: Option<usize>,
    }

    impl TrickleReader {
        fn new(bytes: &[u8], bytes_per_read: usize) -> Self {
            Self {
                bytes: bytes.to_vec(),
                at: 0,
                bytes_per_read,
                ready: false,
                fail_after: None,
            }
        }
    }

    impl AsyncRead for TrickleReader {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            context: &mut std::task::Context<'_>,
            buffer: &mut [u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            if !self.ready {
                self.ready = true;
                context.waker().wake_by_ref();
                return std::task::Poll::Pending;
            }
            self.ready = false;
            if self
                .fail_after
                .is_some_and(|fail_after| self.at >= fail_after)
            {
                return std::task::Poll::Ready(Err(std::io::Error::other("the disk went away")));
            }
            let end = (self.at + self.bytes_per_read)
                .min(self.bytes.len())
                .min(self.at + buffer.len());
            let read = end - self.at;
            buffer[..read].copy_from_slice(&self.bytes[self.at..end]);
            self.at = end;
            std::task::Poll::Ready(Ok(read))
        }
    }

    /// Reads arrive in pieces of any size, but blocks are cut at exactly the block size, so range
    /// reads, which find a byte by assuming that, still land on it.
    #[tokio::test]
    async fn put_reader_cuts_exact_blocks_from_reads_of_any_size() -> Result<()> {
        let blobs = ram_blobs(4).await;
        let data: Vec<u8> = (0..=99).collect();
        let id = blobs
            .put_reader(TrickleReader::new(&data, 3), &Default::default())
            .await?;
        assert_eq!((id.block_length, id.byte_length), (25, 100));
        for index in 0..id.block_length {
            assert_eq!(
                blobs
                    .core()
                    .get(id.block_offset + index)
                    .await?
                    .unwrap()
                    .len(),
                4
            );
        }
        assert_eq!(blobs.get(&id, &Default::default()).await?, data);
        assert_eq!(
            blobs.get(&id, &opts(Some(37), Some(5), None)).await?,
            data[37..42]
        );
        Ok(())
    }

    /// More blocks than one append takes, and a length that is not a whole number of blocks.
    #[tokio::test]
    async fn put_reader_appends_a_large_blob_in_batches() -> Result<()> {
        let blobs = ram_blobs(2).await;
        let data: Vec<u8> = (0..(BLOCKS_PER_APPEND * 2 * 3 + 1))
            .map(|n| n as u8)
            .collect();
        let id = blobs.put_reader(&data[..], &Default::default()).await?;
        assert_eq!(id.block_length as usize, BLOCKS_PER_APPEND * 3 + 1);
        assert_eq!(blobs.get(&id, &Default::default()).await?, data);
        Ok(())
    }

    #[tokio::test]
    async fn put_reader_of_nothing_is_an_empty_blob() -> Result<()> {
        let blobs = ram_blobs(4).await;
        blobs.put(b"before", &Default::default()).await?;
        let id = blobs.put_reader(&b""[..], &Default::default()).await?;
        assert_eq!((id.block_length, id.byte_length), (0, 0));
        assert_eq!((id.block_offset, id.byte_offset), (2, 6));
        Ok(())
    }

    /// A put started while a slow one is under way waits for it, so neither blob's blocks are
    /// split by the other's.
    #[tokio::test]
    async fn puts_wait_for_each_other_so_blobs_stay_contiguous() -> Result<()> {
        let blobs = ram_blobs(2).await;
        let slow: Vec<u8> = (0..40).collect();
        let options = PutOptions::default();
        let (slow_id, quick_id) = tokio::join!(
            blobs.put_reader(TrickleReader::new(&slow, 1), &options),
            async {
                tokio::task::yield_now().await;
                blobs.put(b"quick!", &options).await
            },
        );
        let (slow_id, quick_id) = (slow_id?, quick_id?);
        assert_eq!(blobs.get(&slow_id, &Default::default()).await?, slow);
        assert_eq!(blobs.get(&quick_id, &Default::default()).await?, b"quick!");
        assert_eq!(
            quick_id.block_offset, slow_id.block_length,
            "after the slow one"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_failed_read_is_an_error() {
        let blobs = ram_blobs(4).await;
        let mut reader = TrickleReader::new(&[7; 20], 4);
        reader.fail_after = Some(8);
        assert!(matches!(
            blobs.put_reader(reader, &Default::default()).await,
            Err(Error::Read(_))
        ));
    }

    #[tokio::test]
    async fn put_honors_a_per_blob_block_size() -> Result<()> {
        let blobs = ram_blobs(10).await;
        let data = b"abcdefghijklmnopqrst"; // 20 bytes

        let fine = blobs
            .put(
                data,
                &PutOptions {
                    block_size: Some(4),
                },
            )
            .await?;
        assert_eq!(fine.block_length, 5);
        let coarse = blobs.put(data, &Default::default()).await?;
        assert_eq!(coarse.block_length, 2);
        // Zero means "unset", as in JS, rather than dividing by zero.
        let zero = blobs
            .put(
                data,
                &PutOptions {
                    block_size: Some(0),
                },
            )
            .await?;
        assert_eq!(zero.block_length, 2);

        for id in [&fine, &coarse, &zero] {
            assert_eq!(blobs.get(id, &Default::default()).await?, data);
            assert_eq!(blobs.get(id, &opts(Some(9), Some(4), None)).await?, b"jklm");
            assert_eq!(blobs.get(id, &opts(Some(19), None, None)).await?, b"t");
        }

        // The finely chunked blob really is stored in 4 byte blocks.
        assert_eq!(
            chunks(&blobs, &fine, &Default::default()).await?,
            vec![
                b"abcd".to_vec(),
                b"efgh".to_vec(),
                b"ijkl".to_vec(),
                b"mnop".to_vec(),
                b"qrst".to_vec()
            ]
        );
        Ok(())
    }

    /// Recovering the block size from the blob's first block assumes uniform chunking, which
    /// holds for anything `put` wrote but not for blocks appended by hand. A read that would make
    /// no progress has to error rather than spin.
    #[tokio::test]
    async fn read_stream_reports_a_short_block_and_stops() -> Result<()> {
        let blobs = ram_blobs(10).await;
        // Deliberately non-uniform: 10, then 2, then 8.
        blobs
            .core()
            .append_batch(&[vec![b'a'; 10], vec![b'b'; 2], vec![b'c'; 8]])
            .await?;
        let id = GetBlob {
            block_offset: 0,
            byte_length: 20,
            block_map_length: None,
        };

        // Byte 13 lands in block 1 at offset 3, but block 1 holds only 2 bytes.
        let mut stream = std::pin::pin!(blobs.read_stream(&id, &opts(Some(13), None, None)));
        let first = stream.next().await.expect("a chunk is yielded");
        assert!(
            matches!(first, Err(Error::ShortBlock(1))),
            "expected ShortBlock(1), got {first:?}"
        );
        assert!(stream.next().await.is_none());

        // An empty first block gives no block size to seek with.
        let blobs = ram_blobs(10).await;
        blobs.core().append_batch(&[vec![], vec![b'a'; 10]]).await?;
        let id = GetBlob {
            block_offset: 0,
            byte_length: 10,
            block_map_length: None,
        };
        let res = blobs.get(&id, &opts(Some(1), None, None)).await;
        assert!(
            matches!(res, Err(Error::ShortBlock(0))),
            "expected ShortBlock(0), got {res:?}"
        );
        Ok(())
    }
}
