# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.3](https://github.com/kofta999/tensou/compare/tensou-v0.3.2...tensou-v0.3.3) (2026-12-24)


### Bug Fixes

* **core:** allow overriding config path for cross-platform tests ([6c86402](https://github.com/kofta999/tensou/commit/6c86402c86ca27dcaca91399245f3a51a027a9b8))

## [0.3.2](https://github.com/kofta999/tensou/compare/tensou-v0.3.1...tensou-v0.3.2) (2026-12-24)


### Bug Fixes

* **core:** make pause signaling reliable on Windows and fix test mtime handles ([f31812b](https://github.com/kofta999/tensou/commit/f31812b8b8f6ba9a9366853fbddb3b0ed764ea0b))

## [0.3.1](https://github.com/kofta999/tensou/compare/tensou-v0.3.0...tensou-v0.3.1) (2026-12-24)


### Bug Fixes

* **core:** normalize manifest paths to forward slashes on Windows ([101aea7](https://github.com/kofta999/tensou/commit/101aea790d0d6c3199549ac60c31b5a52cff6f59))

## [0.3.0](https://github.com/kofta999/tensou/compare/tensou-v0.2.1...tensou-v0.3.0) (2026-12-24)


### Features

* **cli:** expose more flags ([c9b9152](https://github.com/kofta999/tensou/commit/c9b9152c27efed03699403d2b8bf33911431e49e))
* **cli:** expose more flags and improve CLI experience ([b874379](https://github.com/kofta999/tensou/commit/b87437916001b43732709cbcfc1ed340e0591383))
* **cli:** improve logging and colorize cli outputs ([8ba31c2](https://github.com/kofta999/tensou/commit/8ba31c258570af4cfeea9cbc856c2cb7ccab2392))
* **core:** expose transport config ([d953fcc](https://github.com/kofta999/tensou/commit/d953fccd463f2c85fcdc9e861d0bfae5df11c3a5))
* **core:** expose transport config ([6b45109](https://github.com/kofta999/tensou/commit/6b45109c3daf8d2a7931b2f3c6bc40c9b81702e4))
* **gui:** polish UX, transfer progress, and resume handling ([dcc3dfc](https://github.com/kofta999/tensou/commit/dcc3dfc3c17b2d24837a54ecf81e3704d53d4273))
* several gui improvments ([e618ed2](https://github.com/kofta999/tensou/commit/e618ed26772b0fd094657e24c4f29ac2f996fee3))


### Bug Fixes

* cache top level targets for each transfer to not resend on unique names ([51a7899](https://github.com/kofta999/tensou/commit/51a789916a99173f89b897cd66df05ecc18da273))
* **core, gui:** pausing transfers mid-chunk transfer cancels it ([6887b44](https://github.com/kofta999/tensou/commit/6887b443e3cfae7f93575debb5acedbc847c7071))
* **core/discovery:** sanitize hostnames and prefer local ips ([e77a1ed](https://github.com/kofta999/tensou/commit/e77a1ed5265a4c16d286e020cd5012e49465657b))
* **core/disk:** cache parent dirs and write modified and data inside same file instance ([97f635e](https://github.com/kofta999/tensou/commit/97f635e0bed87eb6e61b4fe5e152d0c6e4e7b4a0))
* **core/send:** improve send perf by batching record write in small files ([5d31c55](https://github.com/kofta999/tensou/commit/5d31c55364e8eb38e5f4e06ea267c0e04d7a3728))
* **core/writer:** setting mtime on windows ([15e7b41](https://github.com/kofta999/tensou/commit/15e7b419b1cb5e70ffa85b9c98f097f245587e1f))
* **core:** deliver pause/cancel state via reliable stream reset ([c43248b](https://github.com/kofta999/tensou/commit/c43248b86ad634119b8722f998ee3714f37a4ad4))
* **core:** increase quic timeouts ([80f42f7](https://github.com/kofta999/tensou/commit/80f42f711cf77a18e6039ea1a6831a864e3657c2))
* **core:** make small-file writes and resume state robust ([ab27159](https://github.com/kofta999/tensou/commit/ab27159470fa76dff972ac6a86884ba486bc7826))
* **core:** paralleize both small and large send streams ([e52ec4f](https://github.com/kofta999/tensou/commit/e52ec4f71dd2bbb318810c81dac242c4afb4ad97))
* **core:** use dua-core instead of walkdir ([aa4972a](https://github.com/kofta999/tensou/commit/aa4972ab2e8ca035cdd29952bc761f87de5eb3a3))
* **core:** use dua-core instead of walkdir ([3456cd5](https://github.com/kofta999/tensou/commit/3456cd5e71a7900ebd750745156c98f600f43e47))
* improve config error handling; gui port assignment ([20fae52](https://github.com/kofta999/tensou/commit/20fae520fe63d17f2f34f2de763dfdcf1c3e932b))
* move transport_config init to callsites; add config tests ([b97e6f6](https://github.com/kofta999/tensou/commit/b97e6f609ec85714dac2493cb59c35bb3b6c9e0b))
* move transport_config init to callsites; add config tests ([332a612](https://github.com/kofta999/tensou/commit/332a61201379ae4a2b2e6f36e40b445cadbdc058))
* various performance fixes ([c698a7e](https://github.com/kofta999/tensou/commit/c698a7e0efa2b73eb5e46475d3b7434480f9788b))

## [0.2.1](https://github.com/kofta999/tensou/compare/tensou-v0.2.0...tensou-v0.2.1) (2026-12-01)


### Bug Fixes

* **core/net:** include chunk stream acceptance into first_error to cleanly exit on error ([9a56971](https://github.com/kofta999/tensou/commit/9a5697186b0700582b4ba0eaad20f9381297a56f))
* **core/net:** validate relative paths for small files ([d6bda9e](https://github.com/kofta999/tensou/commit/d6bda9eb9f2b89702137e1b9bde720b27e98e99c))
* **core:** add size and modified to state file to improve file checks ([fb35854](https://github.com/kofta999/tensou/commit/fb358549d9e6bfbc41aa38932a50ab3e186fa9fa))
* **core:** add stream_small_files to reconnect loop and improve small file error handling ([08c1828](https://github.com/kofta999/tensou/commit/08c18288dcad2b391539817f7a2baf66b979e65c))
* **core:** convert large_files_state into a hashmap to prevent racing issues from id gen ([ece54e9](https://github.com/kofta999/tensou/commit/ece54e983ec4a682117754f32f36a41e0dab91dd))
* **core:** improve connection error detection ([f801797](https://github.com/kofta999/tensou/commit/f8017978d870160334d02f87700a6c95422b53ff))
* multiple perf and correctness fixes; CI benching ([88f2cdd](https://github.com/kofta999/tensou/commit/88f2cdd28b182b873edb56a758610466bdeb5953))

## [0.2.0](https://github.com/kofta999/tensou/compare/tensou-v0.1.0...tensou-v0.2.0) (2026-08-05)


### Features

* add basic small file batching ([f02328f](https://github.com/kofta999/tensou/commit/f02328f6ccb83d53799976b231403f79b8e3b87a))
* add basic small file batching ([6cdfe02](https://github.com/kofta999/tensou/commit/6cdfe025f5d66db4e12eff26f72f64f4550092fa))
* add modified time sync and observer integration ([134e0a7](https://github.com/kofta999/tensou/commit/134e0a765148253f907b28e6328630b67aa1fe07))


### Bug Fixes

* **bench:** use only source path for transfer benches ([c86cbc6](https://github.com/kofta999/tensou/commit/c86cbc616de4d25ba72fc0f7ed9e33f877a4c0b3))
* **ci:** define explicit version in subcrate Cargo.toml for release-please ([1de5e3d](https://github.com/kofta999/tensou/commit/1de5e3dc99e77c0cd594bc69da329c8cf421e02f))
* **ci:** fix release-please action repo and subcrate workspace version parsing ([22216ff](https://github.com/kofta999/tensou/commit/22216ffeeaede72e9443ab427bd4eed1a9310906))
* **ci:** pass custom secret token to release-please action ([5bc727c](https://github.com/kofta999/tensou/commit/5bc727cf0a770b7c2b5505c0dbe8a91175f44e7f))
* **ui:** bytes calculation in transfer bar ([d118337](https://github.com/kofta999/tensou/commit/d1183377cab696d044a3fb4d3e4019597a92b241))


### Performance Improvements

* improve file transfer performance ([ef1c235](https://github.com/kofta999/tensou/commit/ef1c235f430e18ad0400313028bc71a9cfc097d6))

## [Unreleased]

## [0.1.0](https://github.com/kofta999/tensou/releases/tag/v0.1.0) - 2026-07-12

### Added

- add reconnection
- *(gui/cli)* support resume progress bars starting at bytes_done and correct speed calculation
- add clipboard / text sending
- ui overhaul
- add session transfer history
- add disk space verification
- improve settings page
- improve config and discovery
- add transfer cancellation
- *(gui)* add basic functionality
- prevent file overwrite
- impl graceful shutdown
- set custom ip and port when sending
- add transfer confirmation
- add progress bars
- improve cli experience
- add basic service discovery
- add multiple file transfers
- add quic networking

### Fixed

- add app icon to slint
- remove panic abort as tasks could panic
- hide console on windows
- perf optimization for transfer (temp)
- broken resumes with folders when overwrite is disabled
- *(ci)* move packager config to cargo.toml
- *(ci)* use correct packager package name
- ui improvments
- network optimizations

### Other

- add release plz
- add readme
- use standard transfer id for resume and storage prep
- remove macos from ci
- add logging
- *(ci)* make ci on manual trigger only (temp)
- fix lints
- use correct branch
- add release workflow
- use crates
- create background and callbacks modules
- improve UI
- create command files
- *(gui)* slint
- move receiverdaemon to recv.rs
- use config
- code structure and reduce duplication
- use observer pattern instead of broadcast channel for transferevents
- fix tests and use trait for consent
- remove clutter in types
- 10x performance improvments
- create net module
- initial commit
