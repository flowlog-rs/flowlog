# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.5.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-common-v0.4.2...flowlog-common-v0.5.0) - 2026-12-31

### Added

- [**breaking**] intern recursive algebraic data type values under --str-intern ([#777](https://github.com/flowlog-rs/flowlog/pull/777))
- [**breaking**] return compile warnings as values, and show them in cargo build ([#768](https://github.com/flowlog-rs/flowlog/pull/768))
- *(planner)* always plan with optimized layouts ([#745](https://github.com/flowlog-rs/flowlog/pull/745))
- *(planner)* enable native physical layout optimization ([#702](https://github.com/flowlog-rs/flowlog/pull/702))
- compile algebraic data types with fieldless variants ([#705](https://github.com/flowlog-rs/flowlog/pull/705))

### Fixed

- *(parser)* show a diagnostic in the file its text was written in ([#770](https://github.com/flowlog-rs/flowlog/pull/770))
- *(parser)* refuse component instances nested past a limit ([#683](https://github.com/flowlog-rs/flowlog/pull/683))

## [0.4.2](https://github.com/flowlog-rs/flowlog/compare/flowlog-common-v0.4.1...flowlog-common-v0.4.2) - 2026-11-23

### Added

- support rows wider than 12 columns ([#635](https://github.com/flowlog-rs/flowlog/pull/635))

## [0.4.1](https://github.com/flowlog-rs/flowlog/compare/flowlog-common-v0.4.0...flowlog-common-v0.4.1) - 2026-11-21

### Other

- dual-license under MIT OR Apache-2.0 ([#451](https://github.com/flowlog-rs/flowlog/pull/451))

## [0.4.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-common-v0.3.0...flowlog-common-v0.4.0) - 2026-10-19

### Added

- [**breaking**] give every collection the weight of its own mutability ([#393](https://github.com/flowlog-rs/flowlog/pull/393))

## [0.3.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-common-v0.2.0...flowlog-common-v0.3.0) - 2026-09-23

### Other

- [**breaking**] goodbye SIP ([#365](https://github.com/flowlog-rs/flowlog/pull/365))

## [0.2.0](https://github.com/flowlog-rs/flowlog/compare/flowlog-common-v0.1.0...flowlog-common-v0.2.0) - 2026-09-14

### Fixed

- *(common)* enable clap derive for standalone builds ([#338](https://github.com/flowlog-rs/flowlog/pull/338))

### Other

- [**breaking**] drop extended execution modes and loop blocks ([#286](https://github.com/flowlog-rs/flowlog/pull/286))

## [0.1.0](https://github.com/flowlog-rs/flowlog/releases/tag/flowlog-common-v0.1.0) - 2026-07-26

### Added

- *(profiler)* periodically flush metrics during incremental commits ([#267](https://github.com/flowlog-rs/flowlog/pull/267))
- *(profiler)* periodically flush metrics during batch runs ([#246](https://github.com/flowlog-rs/flowlog/pull/246))

### Fixed

- *(codegen)* deterministic `ord` via single-thread fact interning ([#208](https://github.com/flowlog-rs/flowlog/pull/208))

### Other

- *(release)* prep first crates.io publish; flowlog-compiler 0.5.0 ([#268](https://github.com/flowlog-rs/flowlog/pull/268))
- factor out `flowlog-common` and `flowlog-parser` ([#196](https://github.com/flowlog-rs/flowlog/pull/196))
