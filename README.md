# Rithmic Trade Copier

An experimental Rust service for copying normalized trade events to one or
more Rithmic accounts. It includes a durable SQLite spool, retry handling,
symbol conversion, dry-run support, and terminal views for quotes and account
state.

> [!WARNING]
> This software can place live orders. It is provided without warranty. Test
> with a Rithmic test or paper-trading environment, enable `dry_run`, and set
> conservative quantity limits before considering live use.

## Setup

1. Install a current Rust toolchain.
2. Copy `config.example.toml` to `config.toml`.
3. Keep credentials out of the configuration file when possible and supply
   them through environment variables.
4. Start in dry-run mode:

   ```toml
   [app]
   dry_run = true
   max_qty = 1
   ```

5. Run the copier:

   ```sh
   cargo run -- --config config.toml
   ```

`config.toml`, `.env` files, SQLite spool files, and build output are ignored
by Git.

## Input

The default input mode tails a JSONL trade log. See `config.example.toml` for
the available file, stdin, TCP, account, retry, and Rithmic settings.

## License

Licensed under either Apache License 2.0 or the MIT license, at your option.
