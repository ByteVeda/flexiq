// AUTO-GENERATED from /bench/results/latest.json by scripts/sync-benchmarks.mjs — do not edit directly.
// The numbers come from `bench/run.py`; to change them, re-run the harness and commit its artifact.

/** One entrant's row. Every field is measured, none is derived in the browser. */
export interface BenchmarkRuntime {
  id: string;
  engine: string;
  engineVersion: string;
  language: string;
  backend: string;
  /** What "concurrency 4" meant for this entrant, in its own units. */
  concurrencyModel: string;
  enqueuePerSecond: number;
  drainPerSecond: number;
  /** Jobs still unfinished when submission stopped — measured, not inferred. */
  backlogAtSubmitEnd: number | null;
  latencyMs: { p50: number; p95: number; p99: number; max: number };
  idle: { cpuPct: number; rssMb: number };
  /** Redis commands per job from an `INFO commandstats` delta; null off Redis. */
  commandsPerJob: number | null;
}

export interface BenchmarkRun {
  runId: string;
  generatedAt: string;
  source: string;
  scenario: { jobs: number; payloadBytes: number; concurrency: number; warmupJobs: number };
  machine: {
    os: string;
    cpu: string;
    cores: number;
    ramGb: number;
    python: string;
    node: string | null;
  };
  /** Null when the run had no Redis-backed entrants. */
  redis: {
    kind: string;
    provider: string;
    region: string | null;
    version: string;
    rttMsAvg: number | null;
  } | null;
  runtimes: BenchmarkRuntime[];
  /** Caveats written by the harness, rendered verbatim beside the chart. */
  notes: string[];
}

export const BENCHMARK: BenchmarkRun = {
  "runId": "202612172211009f5c",
  "generatedAt": "2026-12-17T17:07:21Z",
  "source": "bench/run.py",
  "scenario": {
    "jobs": 500,
    "payloadBytes": 256,
    "concurrency": 4,
    "warmupJobs": 50
  },
  "machine": {
    "os": "Linux 7.0.0-44-generic",
    "cpu": "AMD Ryzen 5 5600H with Radeon Graphics",
    "cores": 12,
    "ramGb": 13.5,
    "python": "3.12.12",
    "node": "v24.12.0"
  },
  "redis": {
    "kind": "remote",
    "provider": "Redis Cloud",
    "region": null,
    "version": "8.8.0",
    "rttMsAvg": 36.57
  },
  "runtimes": [
    {
      "id": "flexiq-redis",
      "engine": "FlexiQ",
      "engineVersion": "2.0.0",
      "language": "Python 3.12.12",
      "backend": "redis",
      "concurrencyModel": "4 worker threads (workers=4)",
      "enqueuePerSecond": 7.2,
      "drainPerSecond": 1.1,
      "backlogAtSubmitEnd": 430,
      "latencyMs": {
        "p50": 194350.51,
        "p95": 385088.42,
        "p99": 397622.15,
        "max": 404984.6
      },
      "idle": {
        "cpuPct": 0.47,
        "rssMb": 45.1
      },
      "commandsPerJob": 50.33
    },
    {
      "id": "celery-redis",
      "engine": "Celery",
      "engineVersion": "5.6.3",
      "language": "Python 3.12.12",
      "backend": "redis",
      "concurrencyModel": "4 prefork processes (-c 4, Celery's default pool)",
      "enqueuePerSecond": 26.5,
      "drainPerSecond": 13,
      "backlogAtSubmitEnd": 256,
      "latencyMs": {
        "p50": 9662.97,
        "p95": 18713,
        "p99": 19481.86,
        "max": 19682.21
      },
      "idle": {
        "cpuPct": 0.07,
        "rssMb": 211.9
      },
      "commandsPerJob": 10.32
    },
    {
      "id": "dramatiq-redis",
      "engine": "Dramatiq",
      "engineVersion": "2.2.1",
      "language": "Python 3.12.12",
      "backend": "redis",
      "concurrencyModel": "1 process x 4 threads (--processes 1 --threads 4)",
      "enqueuePerSecond": 28.9,
      "drainPerSecond": 28.9,
      "backlogAtSubmitEnd": 1,
      "latencyMs": {
        "p50": 40.42,
        "p95": 65.81,
        "p99": 191.63,
        "max": 483.69
      },
      "idle": {
        "cpuPct": 0.1,
        "rssMb": 53.6
      },
      "commandsPerJob": 14.49
    },
    {
      "id": "rq-redis",
      "engine": "RQ",
      "engineVersion": "2.12.0",
      "language": "Python 3.12.12",
      "backend": "redis",
      "concurrencyModel": "4 `rq worker` processes (forks a child per job — RQ's default)",
      "enqueuePerSecond": 14.9,
      "drainPerSecond": 4.6,
      "backlogAtSubmitEnd": 344,
      "latencyMs": {
        "p50": 37014.15,
        "p95": 71909.94,
        "p99": 75322.99,
        "max": 75998.58
      },
      "idle": {
        "cpuPct": 0,
        "rssMb": 131.6
      },
      "commandsPerJob": 60.26
    },
    {
      "id": "bullmq-redis",
      "engine": "BullMQ",
      "engineVersion": "6.3.8",
      "language": "Node v24.12.0",
      "backend": "redis",
      "concurrencyModel": "4 concurrent jobs in one process (concurrency: 4)",
      "enqueuePerSecond": 29.1,
      "drainPerSecond": 29.1,
      "backlogAtSubmitEnd": 4,
      "latencyMs": {
        "p50": 48.98,
        "p95": 149.16,
        "p99": 168.28,
        "max": 388.04
      },
      "idle": {
        "cpuPct": 0.03,
        "rssMb": 92.7
      },
      "commandsPerJob": 39.47
    },
    {
      "id": "flexiq-node-redis",
      "engine": "FlexiQ",
      "engineVersion": "2.0.0",
      "language": "Node v24.12.0",
      "backend": "redis",
      "concurrencyModel": "4 concurrent jobs in one process (concurrency: 4)",
      "enqueuePerSecond": 6.9,
      "drainPerSecond": 0.9,
      "backlogAtSubmitEnd": 434,
      "latencyMs": {
        "p50": 254822.07,
        "p95": 453616.99,
        "p99": 470315.37,
        "max": 473892.44
      },
      "idle": {
        "cpuPct": 0.6,
        "rssMb": 95.2
      },
      "commandsPerJob": 56.25
    },
    {
      "id": "flexiq-sqlite",
      "engine": "FlexiQ",
      "engineVersion": "2.0.0",
      "language": "Python 3.12.12",
      "backend": "sqlite",
      "concurrencyModel": "4 worker threads (workers=4)",
      "enqueuePerSecond": 6265,
      "drainPerSecond": 124.5,
      "backlogAtSubmitEnd": 492,
      "latencyMs": {
        "p50": 1820.91,
        "p95": 3775.38,
        "p99": 3884.75,
        "max": 3936.48
      },
      "idle": {
        "cpuPct": 0.23,
        "rssMb": 50.4
      },
      "commandsPerJob": null
    },
    {
      "id": "flexiq-node-sqlite",
      "engine": "FlexiQ",
      "engineVersion": "2.0.0",
      "language": "Node v24.12.0",
      "backend": "sqlite",
      "concurrencyModel": "4 concurrent jobs in one process (concurrency: 4)",
      "enqueuePerSecond": 818,
      "drainPerSecond": 266.5,
      "backlogAtSubmitEnd": 309,
      "latencyMs": {
        "p50": 530.66,
        "p95": 1238.51,
        "p99": 1257.79,
        "max": 1264.85
      },
      "idle": {
        "cpuPct": 0.2,
        "rssMb": 101.5
      },
      "commandsPerJob": null
    }
  ],
  "notes": [
    "Every entrant runs its workers and its producer as separate processes, submits serially, and is measured to completion rather than to enqueue.",
    "Concurrency 4 means a different thing to each entrant — see `concurrency_model` on every row.",
    "Each entrant runs with its own defaults. No tuning was applied to any of them.",
    "Redis is remote (Redis Cloud), 36.57 ms average round trip. Every Redis-backed entrant pays that floor on every command, so the absolute numbers are a property of this link as much as of the engines. A colocated Redis moves all of them.",
    "The SQLite rows are a different deployment, not a faster one: a local file against a network service. They are here because no-broker is what FlexiQ is for, not so the local number can stand in for the networked one.",
    "The Redis server's eviction policy is `volatile-lru`, not `noeviction`. Under memory pressure it may drop queued jobs — that affects every Redis-backed entrant equally, but it is a durability caveat on the run rather than a performance one.",
    "One producer submits as fast as it can, so latency here is end-to-end under a load an entrant may not keep up with. Each row records `drain.backlog_at_submit_end` — how many of its jobs were still unfinished the moment submission stopped. Where that is a large share of the run, the percentiles are mostly time spent queued rather than the cost of handling one job, and the completion rate is the result to read. Every entrant received the identical load.",
    "`commands_per_job` is the server-wide `INFO commandstats` delta across an entrant's submit and drain, divided by its job count. It is approximate: on a shared Redis other clients' commands land in the same delta, and the completion writes of up to `concurrency` jobs at each edge of the window can fall on either side of it. It counts commands, not round trips: a pipeline, or a Lua script and the commands it issues, is one round trip but several commands."
  ]
};
