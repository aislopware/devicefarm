//! farm: unified device farm for Android and iOS physical phones, simulators, emulators and vphones.
//!
//! The binary (`src/main.rs`) only parses the command line; everything lives here so that
//! integration tests, fuzz targets and benchmarks can reach it.

pub mod adb;
pub mod agent;
pub mod api;
pub mod client;
pub mod doctor;
pub mod hub;
pub mod local;
pub mod mcp;
pub mod passthrough;
pub mod proto;
pub mod setup;
pub mod tui;
pub mod util;
