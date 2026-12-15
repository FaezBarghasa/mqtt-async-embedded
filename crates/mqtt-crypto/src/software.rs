//! # Software Cryptographic Backend
//!
//! Pure-Rust, zero-allocation `no_std`, 100% safe code implementation of `CryptoBackend`
//! powered by `sha2`, `aes`, and `cbc`.

use crate::traits::CryptoBackend;
use aes::cipher::generic_array::GenericArray;
use aes::cipher::{BlockDecryptMut, BlockEncryptMut, KeyIvInit};
use sha2::Digest;

type Aes128CbcEnc = cbc::Encryptor<aes::Aes128>;
type Aes128CbcDec = cbc::Decryptor<aes::Aes128>;

type Aes256CbcEnc = cbc::Encryptor<aes::Aes256>;
type Aes256CbcDec = cbc::Decryptor<aes::Aes256>;

/// Errors from software crypto operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum SoftwareCryptoError {
    InvalidKeyLength,
    InvalidIvLength,
    InvalidDataLength,
    DecryptionFailed,
}

impl core::fmt::Display for SoftwareCryptoError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidKeyLength => write!(f, "Invalid AES key length (expected 16 or 32 bytes)"),
            Self::InvalidIvLength => write!(f, "Invalid IV length (expected 16 bytes)"),
            Self::InvalidDataLength => {
                write!(f, "Data length is not a multiple of block size (16 bytes)")
            }
            Self::DecryptionFailed => write!(f, "Decryption operation failed"),
        }
    }
}

impl core::error::Error for SoftwareCryptoError {}

/// Pure-Rust software implementation of [`CryptoBackend`].
#[derive(Debug, Default, Clone, Copy)]
pub struct SoftwareCryptoBackend;

impl CryptoBackend for SoftwareCryptoBackend {
    type Error = SoftwareCryptoError;

    async fn sha256(&mut self, input: &[u8], output: &mut [u8; 32]) -> Result<(), Self::Error> {
        let mut hasher = sha2::Sha256::new();
        hasher.update(input);
        let result = hasher.finalize();
        output.copy_from_slice(&result);
        Ok(())
    }

    async fn aes_encrypt(
        &mut self,
        key: &[u8],
        iv: &[u8],
        data: &mut [u8],
    ) -> Result<(), Self::Error> {
        if iv.len() != 16 {
            return Err(SoftwareCryptoError::InvalidIvLength);
        }
        #[allow(clippy::manual_is_multiple_of)]
        if data.len() % 16 != 0 {
            return Err(SoftwareCryptoError::InvalidDataLength);
        }

        let iv_ga = GenericArray::from_slice(iv);

        match key.len() {
            16 => {
                let key_ga = GenericArray::from_slice(key);
                let mut cipher = Aes128CbcEnc::new(key_ga, iv_ga);
                #[allow(clippy::chunks_exact_to_as_chunks)]
                for chunk in data.chunks_exact_mut(16) {
                    let block = GenericArray::from_mut_slice(chunk);
                    cipher.encrypt_block_mut(block);
                }
                Ok(())
            }
            32 => {
                let key_ga = GenericArray::from_slice(key);
                let mut cipher = Aes256CbcEnc::new(key_ga, iv_ga);
                #[allow(clippy::chunks_exact_to_as_chunks)]
                for chunk in data.chunks_exact_mut(16) {
                    let block = GenericArray::from_mut_slice(chunk);
                    cipher.encrypt_block_mut(block);
                }
                Ok(())
            }
            _ => Err(SoftwareCryptoError::InvalidKeyLength),
        }
    }

    async fn aes_decrypt(
        &mut self,
        key: &[u8],
        iv: &[u8],
        data: &mut [u8],
    ) -> Result<(), Self::Error> {
        if iv.len() != 16 {
            return Err(SoftwareCryptoError::InvalidIvLength);
        }
        #[allow(clippy::manual_is_multiple_of)]
        if data.len() % 16 != 0 {
            return Err(SoftwareCryptoError::InvalidDataLength);
        }

        let iv_ga = GenericArray::from_slice(iv);

        match key.len() {
            16 => {
                let key_ga = GenericArray::from_slice(key);
                let mut cipher = Aes128CbcDec::new(key_ga, iv_ga);
                #[allow(clippy::chunks_exact_to_as_chunks)]
                for chunk in data.chunks_exact_mut(16) {
                    let block = GenericArray::from_mut_slice(chunk);
                    cipher.decrypt_block_mut(block);
                }
                Ok(())
            }
            32 => {
                let key_ga = GenericArray::from_slice(key);
                let mut cipher = Aes256CbcDec::new(key_ga, iv_ga);
                #[allow(clippy::chunks_exact_to_as_chunks)]
                for chunk in data.chunks_exact_mut(16) {
                    let block = GenericArray::from_mut_slice(chunk);
                    cipher.decrypt_block_mut(block);
                }
                Ok(())
            }
            _ => Err(SoftwareCryptoError::InvalidKeyLength),
        }
    }
}
