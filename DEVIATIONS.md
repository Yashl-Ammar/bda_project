# Deviations from LibreLog

LibreLog's own code (`~/librelog-repro/parser`, our reproduction) is imported read only and never edited. This file lists every place where this project runs it differently, so each result can be traced to its cause.

## Serial baseline (`pipeline/serial.py`, method `serial`)

No algorithmic change. The main loop of LibreLog's `evaluator.py` is replicated with LibreLog's own functions. Two things differ:
- The model runs behind the shared LLM server (`pipeline/librelog_bridge.py`, ServerPipeline), with the same model, 4-bit loading, greedy decoding, stop tokens and `max_new_tokens`.
- A checkpoint is saved after every group.

Verified identical to the reproduction on Apache, Zookeeper, Linux and Proxifier (`results/serial/NOTES.md`).

## Parallel methods (`pipeline/parallel.py`)

| # | Change | Applies to | Why |
|---|---|---|---|
| D1 | Each group's sampling is seeded from its content: crc32 of its smallest log, combined with the base seed. | Every parallel method, including `single_private` (serial through the same code) | LibreLog samples with Python's global random generator, so results would depend on which process parsed what. Per-group seeds make the same group draw the same sample in every method. Sampling is random only for groups over 200 logs (`adaptive_random_sampling`). |
| D2 | The template memory is shared through Redis. A template one partition adds is pushed to a Redis list, and every partition pulls new templates before each group. | `*_live` | The project's core idea. Templates are re-verified on their original log when pulled, using LibreLog's own `add_regex_template`. |
| D3 | Before parsing a group, a partition claims the group key with an atomic `SET NX EX`. The key is the grouping tree's template for the group plus its length. If another partition holds the claim, it waits until that partition finishes, pulls the new templates, then parses. | `*_live` | Stops two partitions from asking the LLM about the same group at the same time. Waiting is the simple option from `docs/PLAN.md` §2; a crashed claimer's lock expires after `claim_ttl_s`, and claims left by a crash are released on resume. |
| D4 | The bookkeeping file `group.csv` of LibreLog's evaluator is not written. | Every parallel method | It's never read by the algorithm, and it rereads the whole file per group. |
| D5 | Each partition parses only its own logs, in LineId order, with its own grouping tree. | Every partitioned method | This is what partitioning means. Length partitions give exactly LibreLog's groups, because its tree splits by length first. Hash and LSH partitions can change group boundaries. |

`single_private` = serial LibreLog with D1 and D4 only, and is the reference the parallel methods are compared with.
