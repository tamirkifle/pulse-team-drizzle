# Tasks

Each task is one issue on the GitHub Project
[**Pulse build**](https://github.com/users/tamirkifle/projects/1/views/1), titled
with its task ID, for example `ING-04: Validator service`. The issue holds the whole
task: what it consumes and produces, what blocks it, when it is due, and its
done-when check. The board holds who is on it, its status, and whether it is blocked.

This page holds only what the board cannot: how tasks are cut, what counts as a
block, and who owns each pod. The [GitHub Project guide](github-project.md) says how
to use the board.

## How tasks are cut

The build is split into tasks per pod, cut along the [seams](seams.md). Each task
says:

- what it consumes (a contract, or an earlier task)
- what it produces
- what blocks it
- when it is due ([milestones](milestones.md))
- how we know it is done, which is a test-plan check or a contract example

A task ID starts with its pod: `ING-` (Ingestion), `PRC-` (Processing), `STO-`
(Storage & Serving), `REL-` (Reliability/DevOps) or `X-` (Cross-pod). A new task gets
the next ID in its pod. A review follow-up that gets its own issue keeps its task's
ID, for example `ING-02 follow-up: strip only the newline from raw lines`.

## What is yours

The issue says what is required. How you get there is up to you: one PR or several,
a checklist or none. You do not need to open more issues for your own steps.

## What blocks a task

Only an earlier task blocks a task. A contract's open question blocks it through
the task that answers the question, for example ING-01.

- **A block:** the work cannot start until the other task is done. Link it on the
  issue with **Mark as blocked by**. The board shows the task as blocked until every
  blocker is closed.
- **Not a block:** wherever a contract has example messages, the consuming task can
  start against them before its producer is done. Say so in the issue text, and do
  not link it.

## Pods

Owners are per pod (MVP §8). Both owners of a pod are on each of its tasks, and they
agree who does which part. [`.github/CODEOWNERS`](../../.github/CODEOWNERS) requests
their reviews.
Cross-pod tasks name their owner on the issue.

| pod | owners | backups |
|---|---|---|
| Ingestion | Tamir Yirga, Chih-Liang Wang | Yiting Chen |
| Processing | Garima Daryani, Yiting Chen | Tamir Yirga, Richa Sundarbhai Padhariya |
| Storage & Serving | Richa Sundarbhai Padhariya | Garima Daryani, Aryan Singh |
| Reliability/DevOps | Aryan Singh | Chih-Liang Wang |

## Change a task

- **A new task:** ask the Tech Lead first. Then open an issue with the next ID in its
  pod and the same parts as the other issues.
- **A change to a task's scope:** edit the issue, and comment on it to say what
  changed and why.
