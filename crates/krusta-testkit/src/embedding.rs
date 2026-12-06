//! Conformance suite for [`EmbeddingModel`].
//!
//! The order check embeds three unrelated sentences twice, in two different orders, and expects
//! each vector to be nearest to its own sentence's vector from the other call. It holds for
//! real models (small numeric noise between calls is fine) and for any fake whose vectors
//! depend on the text.

use krusta_core::connector::EmbeddingModel;

/// Runs every check against fresh models from `make`.
pub async fn run_all<E: EmbeddingModel, F: Fn() -> E>(make: F) {
    empty_in_empty_out(make()).await;
    one_vector_per_input(make()).await;
    output_follows_input_order(make()).await;
}

fn texts(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| (*s).to_owned()).collect()
}

/// Cosine similarity; 0 when either vector is all zeros.
fn cosine(a: &[f32], b: &[f32]) -> f32 {
    let dot: f32 = a.iter().zip(b).map(|(x, y)| x * y).sum();
    let norm = |v: &[f32]| v.iter().map(|x| x * x).sum::<f32>().sqrt();
    let denominator = norm(a) * norm(b);
    if denominator == 0.0 {
        0.0
    } else {
        dot / denominator
    }
}

/// No inputs, no vectors.
pub async fn empty_in_empty_out(model: impl EmbeddingModel) {
    assert_eq!(
        model.embed(&[]).await.expect("embed (no inputs)"),
        Vec::<Vec<f32>>::new()
    );
}

/// One vector per input, duplicates included, each `dimensions()` long.
pub async fn one_vector_per_input(model: impl EmbeddingModel) {
    let inputs = texts(&["alpha", "beta", "alpha"]);
    let vectors = model
        .embed(&inputs)
        .await
        .expect("embed (with a duplicate)");
    assert_eq!(vectors.len(), inputs.len(), "one vector per input");
    for vector in &vectors {
        assert_eq!(vector.len(), model.dimensions(), "vector width");
    }
}

/// The vector at position `i` belongs to input `i`.
pub async fn output_follows_input_order(model: impl EmbeddingModel) {
    let inputs = texts(&[
        "The cat sleeps on the warm windowsill.",
        "Quarterly revenue grew four percent.",
        "Mix flour, eggs and milk into a batter.",
    ]);
    // Input `i` sits at `(i + n - 1) % n` in the rotated call.
    let n = inputs.len();
    let mut rotated = inputs.clone();
    rotated.rotate_left(1);
    let forward = model.embed(&inputs).await.expect("embed (in order)");
    let other = model.embed(&rotated).await.expect("embed (rotated)");
    assert_eq!(forward.len(), n, "one vector per input");
    assert_eq!(other.len(), n, "one vector per input");
    for (i, vector) in forward.iter().enumerate() {
        let nearest = other
            .iter()
            .enumerate()
            .max_by(|(_, a), (_, b)| cosine(vector, a).total_cmp(&cosine(vector, b)))
            .map(|(j, _)| (j + 1) % n);
        assert_eq!(
            nearest,
            Some(i),
            "the vector of `{}` does not follow its input",
            inputs[i]
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::connector::ModelInfo;
    use krusta_core::{Result, async_trait};

    /// Counts bytes into 8 buckets: different texts give different vectors.
    fn histogram(text: &str) -> Vec<f32> {
        let mut vector = vec![0.0; 8];
        for byte in text.bytes() {
            vector[usize::from(byte % 8)] += 1.0;
        }
        vector
    }

    /// Embeds by byte histogram; `reverse` returns the vectors in reverse order.
    struct Histogram {
        reverse: bool,
    }

    #[async_trait]
    impl EmbeddingModel for Histogram {
        fn info(&self) -> ModelInfo {
            ModelInfo {
                provider: "test".into(),
                model: "histogram".into(),
            }
        }

        fn dimensions(&self) -> usize {
            8
        }

        async fn embed(&self, inputs: &[String]) -> Result<Vec<Vec<f32>>> {
            let mut vectors: Vec<Vec<f32>> = inputs.iter().map(|s| histogram(s)).collect();
            if self.reverse {
                vectors.reverse();
            }
            Ok(vectors)
        }
    }

    /// Fails every call.
    struct Unavailable;

    #[async_trait]
    impl EmbeddingModel for Unavailable {
        fn info(&self) -> ModelInfo {
            Histogram { reverse: false }.info()
        }

        fn dimensions(&self) -> usize {
            8
        }

        async fn embed(&self, _inputs: &[String]) -> Result<Vec<Vec<f32>>> {
            Err(krusta_core::Error::backend("unavailable"))
        }
    }

    #[tokio::test]
    #[should_panic(expected = "embed (no inputs): ")]
    async fn a_failed_call_is_named() {
        empty_in_empty_out(Unavailable).await;
    }

    #[tokio::test]
    async fn a_conforming_model_passes() {
        run_all(|| Histogram { reverse: false }).await;
    }

    #[tokio::test]
    #[should_panic(expected = "does not follow its input")]
    async fn vectors_out_of_order_fail() {
        output_follows_input_order(Histogram { reverse: true }).await;
    }
}
