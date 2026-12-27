# [1.1.0](https://github.com/cactus-platform/cmaestro-scheduler/compare/v1.0.0...v1.1.0) (2026-12-27)


### Features

* keeps the schedules of projects that the API cannot read, and bounds how long a run may find everything busy ([74f00d0](https://github.com/cactus-platform/cmaestro-scheduler/commit/74f00d08dfee9e9acab0fa5a9cedd6c3fd993f64))
* rebuilds the scheduler: cron triggers, runs with retries, destinations and limits ([20dc244](https://github.com/cactus-platform/cmaestro-scheduler/commit/20dc2441b81f5dcbc56d19749f76d23e24e2294c))
* webhook is a kind of Run ([e49e911](https://github.com/cactus-platform/cmaestro-scheduler/commit/e49e9113bd88eac597b22f5689f6118a448d000b))
* workflows as functions, which run again with the results of their steps ([f19886e](https://github.com/cactus-platform/cmaestro-scheduler/commit/f19886e199328a17d6592c7b2d213f3fcc911f35))
* workflows: steps, waits and events, with progress that survives any crash ([550c5fe](https://github.com/cactus-platform/cmaestro-scheduler/commit/550c5fe944bae1b1a588c39a2b90fd18ca1a3c76))

# 1.0.0 (2026-09-04)


### Bug Fixes

* adds create out folder before building in release.yaml ([6a1d951](https://github.com/cactus-platform/cmaestro-scheduler/commit/6a1d9514e2a62fc8f7479f42f0ae93f19ff32321))
* changes module name to cmaestro-scheduler ([e371034](https://github.com/cactus-platform/cmaestro-scheduler/commit/e371034c99b494ef5640c87fff752a747289547b))
* changes module name to cmastro-scheduler ([de6f471](https://github.com/cactus-platform/cmaestro-scheduler/commit/de6f471006f8d6cee70bc442c4b83cfb4c17a125))
* specifies Builds I/O in release.yaml ([d1e1671](https://github.com/cactus-platform/cmaestro-scheduler/commit/d1e16717993cd61168f65fd6e7efb4e2f46e81cd))
* specifies cmaestro-scheduler as root folder in release.yaml ([36ee739](https://github.com/cactus-platform/cmaestro-scheduler/commit/36ee739d26930603cd3f698bd5dc002043e33a94))


### Features

* adds app state management foundation ([e157ec8](https://github.com/cactus-platform/cmaestro-scheduler/commit/e157ec83424c36bc9aabc89025e4c6251d1b9708))
* adds connections management foundation ([e704399](https://github.com/cactus-platform/cmaestro-scheduler/commit/e704399342219c4740a6853ac5d7184df8aee216))
* adds project foundation ([31aaff7](https://github.com/cactus-platform/cmaestro-scheduler/commit/31aaff7e5df244c7533f72080b3a86e408eb0695))
* adds repos management foundation ([03909a4](https://github.com/cactus-platform/cmaestro-scheduler/commit/03909a45619736a5d467def2499035ee4bd48b8d))
* adds runtime configuration management ([853e8ac](https://github.com/cactus-platform/cmaestro-scheduler/commit/853e8ac7024adb5240ebb087b6bd3e19bfdae1d9))
* adds services management foundation ([51e201f](https://github.com/cactus-platform/cmaestro-scheduler/commit/51e201f0f2fc79e3079e6235599c7128bf7e8d7f))
* adds static configuration management ([54f3c81](https://github.com/cactus-platform/cmaestro-scheduler/commit/54f3c815a40f920d15e09baaa9d399726bb0d99a))
* wires bootstrap::newFromEnv into main ([f3740e7](https://github.com/cactus-platform/cmaestro-scheduler/commit/f3740e74b42f3329395698cb7ea16fad099bfe73))
