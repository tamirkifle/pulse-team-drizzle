# GitHub Project guide

How the team tracks the build on the GitHub Project
[**Pulse build**](https://github.com/users/tamirkifle/projects/1/views/2). It is also
on the repo's **Projects** tab.

Every task in [tasks](tasks.md) is one issue on the board, titled with its task ID,
for example `ING-04: Validator service`. Each issue repeats the task's row: what it
consumes and produces, what blocks it, when it is due, and its done-when check.
[tasks](tasks.md) stays the plan. The board tracks who is doing what, and how far
along it is.

## Rules

1. **One task is one issue.** Use the task ID (`ING-`, `PRC-`, `STO-`, `REL-`,
   `X-`) everywhere: in the branch, the PR title and the team chat.
2. **Keep your status current.** Move your card when you start or finish.
3. **Every PR links its issue.** Write `Closes #<issue>` in the PR description.
4. **Link what blocks a task.** In the issue sidebar, under **Relationships**, use
   **Mark as blocked by**. The card then shows a Blocked icon until every blocker
   is closed. If you can start against a contract's examples, it is not a block:
   write it in the issue text instead.
5. **Done means the issue's done-when check passed**, not only that the code merged.

## Status

```
Todo ──► In Progress ──► Done
```

| status | use it when |
|---|---|
| Todo | Nobody has started |
| In Progress | Someone is working on it, or its PR is open |
| Done | The done-when check in the issue passed |

Status says what people are doing. Whether a task can start comes from its
**blocked by** links (rule 4), not from its status.

## Fields

| field | holds |
|---|---|
| Status | Todo, In Progress or Done |
| Pod | Ingestion, Processing, Storage & Serving, Reliability/DevOps or Cross-pod |
| Due | The task's due date, from [milestones](milestones.md) |
| Milestone | The build milestone, from [milestones](milestones.md) |

## Find your work

| view | shows |
|---|---|
| [My Work](https://github.com/users/tamirkifle/projects/1/views/6) | Your open tasks, by status. A Blocked icon means a blocker is still open. |
| [Ready](https://github.com/users/tamirkifle/projects/1/views/3) | Tasks nobody has started and no open task blocks, by pod |
| [Blocked](https://github.com/users/tamirkifle/projects/1/views/4) | Tasks that wait on an open task |
| [Next 7 days](https://github.com/users/tamirkifle/projects/1/views/7) | Open tasks due in the next week or overdue, by milestone |
| [Board](https://github.com/users/tamirkifle/projects/1/views/2), [All Tasks](https://github.com/users/tamirkifle/projects/1/views/1) | Everything, by status or as a table |

- Other filters: `pod:Processing`, `milestone:"Thin slice (Oct 23)"`.
- Both owners of a pod are assigned to each of its tasks. Split the work at sprint
  planning, and unassign yourself from a task that is not yours.

## Work on a task

1. **Start.** Move the card to **In Progress**.
2. **Branch** from `development`: `feature/<task-id>-<short-name>`, for example
   `feature/ing-04-validator`.
3. **Open a PR** into `development`:
   - The title starts with the task ID, for example `ING-04: validator service`.
   - The description says `Closes #<issue>`. This is the issue number, not the task ID.
   - It merges only after CI passes and one reviewer approves.
4. **After the merge,** check that the issue is closed and the card is in **Done**.
   If not, close the issue yourself. GitHub closes issues automatically only on
   merges into the default branch.

## New work

- **A review follow-up:** open an issue titled `<task-id> follow-up: <what>`, and add
  it to the board from the issue's sidebar (**Projects** → Pulse build).
- **A new task:** ask the Tech Lead first. A new task gets the next ID in its pod and
  a row in [tasks](tasks.md).
- **A change to a task's scope:** comment on the issue, and tell the Tech Lead so
  [tasks](tasks.md) changes too.
