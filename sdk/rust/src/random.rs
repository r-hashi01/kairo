//! Random ids, generations and drive tokens (sdk/go/random.go).

use crate::error::Error;
use std::sync::Arc;

pub(crate) const GENERATED_ID_ATTEMPTS: usize = 16;

/// Fills a buffer with random bytes (Options::random; default: the
/// operating system's).
pub type RandomFn = Arc<dyn Fn(&mut [u8]) -> Result<(), String> + Send + Sync>;

#[derive(Clone)]
pub(crate) struct RandomSource(Option<RandomFn>);

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

impl RandomSource {
    pub(crate) fn new(f: Option<RandomFn>) -> RandomSource {
        RandomSource(f)
    }

    fn read(&self, p: &mut [u8]) -> Result<(), String> {
        match &self.0 {
            Some(f) => f(p),
            None => getrandom::fill(p).map_err(|e| e.to_string()),
        }
    }

    pub(crate) fn id(&self) -> Result<String, Error> {
        let mut b = [0u8; 16];
        self.read(&mut b)
            .map_err(|e| Error::Other(format!("kairo: generating id: {e}")))?;
        Ok(hex(&b))
    }

    /// A run's generation (ADR 0097): 128 random bits, in hex.
    pub(crate) fn generation(&self) -> Result<String, Error> {
        let mut b = [0u8; 16];
        self.read(&mut b)
            .map_err(|e| Error::Other(format!("kairo: generating a run's generation: {e}")))?;
        Ok(hex(&b))
    }

    /// A drive lease's token (never 0: no lease), the int32 the other SDKs
    /// use.
    pub(crate) fn token(&self) -> Result<i32, Error> {
        for _ in 0..GENERATED_ID_ATTEMPTS {
            let mut b = [0u8; 4];
            self.read(&mut b)
                .map_err(|e| Error::Other(format!("kairo: generating drive token: {e}")))?;
            let t = i32::from_be_bytes(b);
            if t != 0 {
                return Ok(t);
            }
        }
        Err(Error::Other(format!(
            "kairo: generating drive token: {GENERATED_ID_ATTEMPTS} consecutive zero values"
        )))
    }

    /// A number in [0, 1) (the builtin kairo.random).
    pub(crate) fn float(&self) -> Result<f64, Error> {
        let mut b = [0u8; 8];
        self.read(&mut b)
            .map_err(|e| Error::Other(format!("kairo: random: {e}")))?;
        Ok((u64::from_be_bytes(b) >> 11) as f64 / (1u64 << 53) as f64)
    }
}
