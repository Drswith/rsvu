#![forbid(unsafe_code)]
//! `rsvu-bench-m0`: M0 baseline verification crate for `rsvu` (`DRS-195`).
//!
//! Provides equivalence-verified `aho-corasick + RegexSet` redaction benchmarks
//! and long-session sliding-window budget calibration on the frozen `DRS-194` corpus.

pub mod error;
pub mod redaction;
pub mod window_calib;
