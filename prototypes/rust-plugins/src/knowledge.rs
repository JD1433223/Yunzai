//! Read the original 256-dimensional knowledge file without regenerating it.
use serde_json::Value;
use std::{fs, io, path::Path};

const DIM: usize = 256;
const FILE_LIMIT: u64 = 64 * 1024 * 1024;
const MAX_CHUNKS: usize = 32_000;

pub(crate) struct Knowledge {
    chunks: Vec<Chunk>,
    threshold: f32,
    max: usize,
}

struct Chunk {
    title: String,
    text: String,
    embedding: [f32; DIM],
}

impl Knowledge {
    pub(crate) fn load(path: &Path, threshold: f32, max: usize) -> io::Result<Self> {
        let invalid = |text| io::Error::new(io::ErrorKind::InvalidData, text);
        let meta = fs::symlink_metadata(path)?;
        if !meta.is_file() || meta.len() > FILE_LIMIT {
            return Err(invalid("knowledge.json is not a bounded regular file"));
        }
        let data: Value = serde_json::from_slice(&fs::read(path)?)
            .map_err(|_| invalid("invalid legacy knowledge.json"))?;
        let entries = data["chunks"]
            .as_array()
            .filter(|entries| entries.len() <= MAX_CHUNKS)
            .ok_or_else(|| invalid("invalid legacy knowledge chunks"))?;
        let mut chunks = Vec::with_capacity(entries.len());
        for entry in entries {
            let coordinates = entry["embedding"]
                .as_array()
                .filter(|a| a.len() == DIM)
                .ok_or_else(|| invalid("invalid legacy knowledge vector"))?;
            let mut embedding = [0.0; DIM];
            for (slot, coord) in embedding.iter_mut().zip(coordinates) {
                *slot = coord
                    .as_f64()
                    .filter(|v| (0.0..=1.0).contains(v))
                    .ok_or_else(|| invalid("invalid legacy knowledge coordinate"))?
                    as f32;
            }
            chunks.push(Chunk {
                title: entry["metadata"]["title"]
                    .as_str()
                    .unwrap_or("未命名")
                    .chars()
                    .take(80)
                    .collect(),
                text: entry["content"]
                    .as_str()
                    .ok_or_else(|| invalid("invalid knowledge text"))?
                    .chars()
                    .take(380)
                    .collect(),
                embedding,
            });
        }
        Ok(Self {
            chunks,
            threshold,
            max,
        })
    }

    pub(crate) fn notes(&self, query: &str) -> Vec<String> {
        let vector = vector(query);
        let mut hits: Vec<_> = self
            .chunks
            .iter()
            .enumerate()
            .filter_map(|(i, chunk)| {
                let score = vector
                    .iter()
                    .zip(chunk.embedding)
                    .map(|(a, b)| *a * b)
                    .sum::<f32>();
                (score >= self.threshold).then_some((score, i))
            })
            .collect();
        hits.sort_unstable_by(|(a, i), (b, j)| b.total_cmp(a).then(i.cmp(j)));
        hits.into_iter()
            .take(self.max)
            .map(|(_, i)| {
                let chunk = &self.chunks[i];
                format!("知识库｜{}：{}", chunk.title, chunk.text)
            })
            .collect()
    }
}

fn vector(query: &str) -> [f32; DIM] {
    let mut result = [0.0f32; DIM];
    // Legacy JS hashes UTF-16 code units rather than Unicode scalars.
    let lower = query.chars().take(512).collect::<String>().to_lowercase();
    let input = lower
        .chars()
        .filter(|c| !matches!(c, '\u{feff}') && !c.is_whitespace())
        .collect::<String>()
        .encode_utf16()
        .map(u32::from)
        .collect::<Vec<_>>();
    for &c in &input {
        let index = if (0x4e00..=0x9fff).contains(&c) {
            c * 7 + 13
        } else {
            c * 31 + 7
        };
        result[(index % DIM as u32) as usize] += 1.0;
    }
    for pair in input.windows(2) {
        result[((pair[0] * 31 + pair[1]) % DIM as u32) as usize] += 1.0;
    }
    let length = result.iter().map(|n| n * n).sum::<f32>().sqrt();
    if length > 0.0 {
        for item in &mut result {
            *item /= length;
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn uses_utf16_units_and_ignores_whitespace() {
        assert_eq!(vector("茶 🍵 A"), vector("茶🍵a"));
        assert!((vector("茶🍵a").iter().map(|x| x * x).sum::<f32>() - 1.0).abs() < 1e-6);
        let chars = "🍵".encode_utf16().map(u32::from).collect::<Vec<_>>();
        let output = vector("🍵");
        assert_eq!(chars.len(), 2);
        assert!(output[((chars[0] * 31 + 7) % DIM as u32) as usize] > 0.0);
        assert!(output[((chars[1] * 31 + 7) % DIM as u32) as usize] > 0.0);
    }
}
