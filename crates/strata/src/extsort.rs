//! Sorting `(key, value)` entries in bounded memory, for building store maps
//! of any size: entries collect in a chunk of about [`CHUNK_BYTES`]; a full
//! chunk is sorted and spilled to a temporary file; [`ExternalSort::finish`]
//! merges the runs. Equal keys keep the smallest value (what `sort` then
//! `dedup_by` on the key did).
//!
//! Runs go to `STRATA_TMPDIR` when set, else the system temporary directory,
//! and are unlinked as soon as they are open for merging.

use anyhow::{Context, Result};
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

type Entry = (Vec<u8>, Vec<u8>);
/// The merge's heap: the next entry of each run, smallest first.
type Heads = BinaryHeap<Reverse<(Vec<u8>, Vec<u8>, usize)>>;

/// In-memory budget of one chunk (keys, values and per-entry overhead).
pub const CHUNK_BYTES: usize = 256 << 20;
/// Estimated per-entry overhead of a held entry (two `Vec` headers and
/// allocator slack).
const OVERHEAD: usize = 64;

static RUN: AtomicU64 = AtomicU64::new(0);

pub struct ExternalSort {
    chunk: Vec<Entry>,
    bytes: usize,
    limit: usize,
    runs: Vec<PathBuf>,
}

impl ExternalSort {
    pub fn new() -> Self {
        Self::with_limit(CHUNK_BYTES)
    }

    pub fn with_limit(limit: usize) -> Self {
        Self { chunk: vec![], bytes: 0, limit, runs: vec![] }
    }

    pub fn push(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<()> {
        self.bytes += key.len() + value.len() + OVERHEAD;
        self.chunk.push((key, value));
        if self.bytes >= self.limit {
            self.spill()?;
        }
        Ok(())
    }

    /// Runs spilled so far (for tests and reports).
    pub fn runs(&self) -> usize {
        self.runs.len()
    }

    fn spill(&mut self) -> Result<()> {
        self.chunk.sort_unstable();
        let dir = std::env::var_os("STRATA_TMPDIR").map(PathBuf::from).unwrap_or_else(std::env::temp_dir);
        std::fs::create_dir_all(&dir)?;
        let path = dir.join(format!(
            "strata-sort-{}-{}.run",
            std::process::id(),
            RUN.fetch_add(1, Ordering::Relaxed)
        ));
        let mut f = BufWriter::new(File::create(&path).with_context(|| path.display().to_string())?);
        for (k, v) in self.chunk.drain(..) {
            f.write_all(&(k.len() as u32).to_le_bytes())?;
            f.write_all(&k)?;
            f.write_all(&(v.len() as u32).to_le_bytes())?;
            f.write_all(&v)?;
        }
        f.flush()?;
        self.runs.push(path);
        self.bytes = 0;
        self.chunk = vec![];
        Ok(())
    }

    /// The entries in key order, each key once.
    pub fn finish(mut self) -> Result<Sorted> {
        if self.runs.is_empty() {
            let mut v = std::mem::take(&mut self.chunk);
            v.sort_unstable();
            v.dedup_by(|a, b| a.0 == b.0);
            return Ok(Sorted::Memory(v.into_iter()));
        }
        if !self.chunk.is_empty() {
            self.spill()?;
        }
        let mut readers = vec![];
        for p in std::mem::take(&mut self.runs) {
            let f = File::open(&p).with_context(|| p.display().to_string())?;
            let _ = std::fs::remove_file(&p);
            readers.push(BufReader::with_capacity(1 << 20, f));
        }
        let mut heap = BinaryHeap::new();
        for (i, r) in readers.iter_mut().enumerate() {
            if let Some((k, v)) = read_entry(r)? {
                heap.push(Reverse((k, v, i)));
            }
        }
        Ok(Sorted::Merge { readers, heap, last: None })
    }
}

impl Default for ExternalSort {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for ExternalSort {
    fn drop(&mut self) {
        for p in &self.runs {
            let _ = std::fs::remove_file(p);
        }
    }
}

fn read_entry(r: &mut BufReader<File>) -> Result<Option<Entry>> {
    let mut n = [0u8; 4];
    match r.read_exact(&mut n) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let mut k = vec![0u8; u32::from_le_bytes(n) as usize];
    r.read_exact(&mut k)?;
    r.read_exact(&mut n)?;
    let mut v = vec![0u8; u32::from_le_bytes(n) as usize];
    r.read_exact(&mut v)?;
    Ok(Some((k, v)))
}

pub enum Sorted {
    Memory(std::vec::IntoIter<Entry>),
    Merge {
        readers: Vec<BufReader<File>>,
        heap: Heads,
        last: Option<Vec<u8>>,
    },
}

impl Iterator for Sorted {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Sorted::Memory(it) => it.next().map(Ok),
            Sorted::Merge { readers, heap, last } => loop {
                let Reverse((k, v, i)) = heap.pop()?;
                match read_entry(&mut readers[i]) {
                    Ok(Some((nk, nv))) => heap.push(Reverse((nk, nv, i))),
                    Ok(None) => {}
                    Err(e) => return Some(Err(e)),
                }
                if last.as_deref() == Some(k.as_slice()) {
                    continue;
                }
                *last = Some(k.clone());
                return Some(Ok((k, v)));
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entries() -> Vec<Entry> {
        // Out of order, with duplicate keys carrying different values.
        (0..20_000u32)
            .map(|i| {
                let k = (i * 7919 % 5_000).to_be_bytes().to_vec();
                (k, format!("v{}", i % 3).into_bytes())
            })
            .collect()
    }

    fn expected() -> Vec<Entry> {
        let mut v = entries();
        v.sort();
        v.dedup_by(|a, b| a.0 == b.0);
        v
    }

    #[test]
    fn merging_spilled_runs_equals_an_in_memory_sort() {
        let mut s = ExternalSort::with_limit(4_096);
        for (k, v) in entries() {
            s.push(k, v).unwrap();
        }
        assert!(s.runs() > 10, "small limit spills");
        let got: Vec<Entry> = s.finish().unwrap().collect::<Result<_>>().unwrap();
        assert_eq!(got, expected());
    }

    #[test]
    fn small_inputs_stay_in_memory() {
        let mut s = ExternalSort::new();
        for (k, v) in entries() {
            s.push(k, v).unwrap();
        }
        assert_eq!(s.runs(), 0);
        let got: Vec<Entry> = s.finish().unwrap().collect::<Result<_>>().unwrap();
        assert_eq!(got, expected());
    }
}
