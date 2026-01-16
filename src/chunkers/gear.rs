use std::fmt::{Debug, Formatter};

use cdc_chunkers::SizeParams;

use crate::{Chunk, Chunker};

/// Chunker that utilizes Gear CDC algorithm.
pub struct GearChunker {
    params: Option<cdc_chunkers::gear::ChunkerParams>,
    sizes: SizeParams,
}

impl GearChunker {
    pub fn new(sizes: SizeParams) -> Self {
        Self {
            params: Some(cdc_chunkers::gear::ChunkerParams::new()),
            sizes,
        }
    }
}

impl Default for GearChunker {
    fn default() -> Self {
        GearChunker::new(SizeParams::gear_default())
    }
}

impl Debug for GearChunker {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "GearCDC, sizes: {:?}", self.sizes)
    }
}

impl Chunker for GearChunker {
    fn chunk_data(&mut self, data: &[u8], empty: Vec<Chunk>) -> Vec<Chunk> {
        let mut chunker = cdc_chunkers::gear::Chunker::with_params(
            data,
            self.params.take().unwrap(),
            self.sizes,
        );
        let mut chunks = empty;
        loop {
            match chunker.next() {
                None => break,
                Some(chunk) => chunks.push(Chunk::new(chunk.pos, chunk.len)),
            }
        }

        self.params = Some(chunker.give_params());
        chunks
    }

    fn estimate_chunk_count(&self, data: &[u8]) -> usize {
        data.len() / self.sizes.min
    }
}
