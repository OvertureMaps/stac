#![doc = include_str!("../README.md")]

pub mod error;
pub mod stac;
pub mod storage;

pub use error::{Error, Result, ResultExt};
