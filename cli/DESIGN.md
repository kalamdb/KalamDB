# Kalam CLI design

Human output goes through `src/design.rs` and `src/terminal_ui.rs`. Command code passes plain text. It does not assemble ANSI strings.

`--agent`, `--json`, and `--csv` skip this chrome. Agent events, JSON, and CSV stay on their existing streams. Color and glyphs are separate: `--no-color` / `NO_COLOR` removes color, `KALAM_ASCII=1` or `TERM=dumb` switches to ASCII marks.

## Header

```
◆ kalam dev
```

```
◆ kalam sign in

  Server    http://localhost:2900
  Source    local default

❯ Username:
❯ Password:

  Ctrl+C to cancel
```

Secondary lines use two-space indentation. Labels align by character count.

## Marks

| Meaning | Unicode | ASCII |
| --- | --- | --- |
| Brand | ◆ | * |
| Prompt | ❯ | > |
| Running | ⠋ | * |
| Success | ✓ | + |
| Failure | ✗ | x |
| Pending | ○ | o |
| Active | ● | * |
| Warning | ! | ! |
| Detail | ↳ | > |
| Skipped or cancelled | – | - |

Cyan is brand, prompts, and values. Green is success. Yellow is warning. Red is failure. Blue is information. Gray is secondary. The terminal's own foreground is primary text. Do not use color as the only signal.

The spinner frames are `⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏` at 80ms. A task that finishes in under 100ms does not invent a duration. `--no-spinner` and a non-TTY print the same sentence without animation.

Workflow status lines keep the `[cli]` prefix so logs and agents can find them: `[cli] ! port in use`. Service logs keep `[server]` and `[app]`.

## SQL tables

Query tables keep the boxed grid (`┌`, `│`, `├`, `└`). Width is measured in characters. JSON and CSV are unchanged and are not truncated.

## Commands

Everyday: `dev`, `dev start|status|logs|stop`, `dev --exec`, `up`, `down`, `status`, `instances` (`servers`, `list`), `logs`.

Get started: `init`, `login`, `logout`, `whoami`, `link`.

Database: `schema gen`, `db migrate`, `db reset`, `db seed`, `db migration create|status|seal|retry|repair`.

Release: `deploy`, `deploy --dry-run`, `functions build|status|revisions|rollback|logs|runtime|override`.

Maintenance: `doctor`, `doctor --strict`, `update`, `version`, `token create`, `invite`.

SQL shell meta-commands stay on their existing paths: `\help`, `\quit`, `\info`, `\history`, `\health`, `\dt`, `\d`, `\as`, `\format`, `\refresh`, `\stats`, `\sessions`, `\flush`, `\consume`, `\export`, `\import`, plus cluster list, snapshot, purge, election, transfer, rebalance, stepdown, clear, and join.

## Input

Prompts end with a colon and a space. EOF is an error. A blank Enter cancels sign-in. A saved username is reused, except `root` is not suggested for a remote server. Expired credentials and a missing refresh token share one line: `Session expired. Sign in again to continue.`
