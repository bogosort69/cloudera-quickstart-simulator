# Cloudera QuickStart Web Simulator

An offline, browser-only TypeScript/Vite teaching simulator. It keeps virtual HDFS data in memory and implements data-driven command and language subsets with explicit errors for unsupported syntax.

## Run

Install Node.js 20 or newer, then run `npm install`, `npm run dev`, and open the local URL printed by Vite.

## Build and deploy

Run `npm run build`; publish the generated `dist/` directory to any static host. No server is required after the static files load.

## Modules

- `src/engines/shared`: HDFS tree, local filesystem, shell tokenizer and command dispatch.
- `src/engines/mapreduce`: data-driven word count, set operations, and matrix multiplication functions.
- `src/engines/hive`: basic SQL DDL, load, filtering, ordering, and aggregates.
- `src/engines/pig`: lazy-like alias pipeline subset for common Pig Latin operators.
- `src/engines/spark`: Scala-style RDD creation, transformations, actions, and lineage.
- `src/main.ts` and `src/style.css`: desktop-style simulator interface.

## Known limitations

This is a functional teaching simulator, not a full CDH 5.13 replacement. Check [`docs/supported-commands.md`](docs/supported-commands.md) for command syntax and [`docs/known-gaps.md`](docs/known-gaps.md) for missing operators, exact-output differences, and desktop limitations.
