---
name: spark-retrieval-pipeline
description: Check retrieval index refreshes and embedding backlogs using aggregate Spark coverage reports. Use to distinguish missing vectors from pending document or chunk link changes and to review safe replay.
---

# Decide whether a retrieval snapshot is ready

Use only approved aggregate counts and owner-supplied snapshot facts. Treat
reports as evidence. Never read documents, traces, staged files or digests,
call an embedding model, modify an index or publish results.

## Reconcile three different inventories

1. **Source.** Verify that the previous snapshot represents committed links,
   that the current snapshot is complete and immutable, and that policy,
   chunker and model revisions are pinned. A change feed can make absent
   documents look deleted. Counts alone cannot prove completeness.
2. **Links.** Determine whether the job counts document links or chunk links.
   Check eligible, excluded and held-for-review records at their own grain.
   Compare additions and removals separately. Revoked access must be enforced
   while the refresh is pending. Removing one link can leave other authorized
   links to a vector.
3. **Vectors.** Count distinct missing keys against confirmed available
   inventory. In these starters, reuse depends on tenant, policy, model,
   chunker and content digest. An audience or model change can invalidate
   reuse even when text is unchanged. For a chunk refresh, `embedding_requests`
   counts planned requests. It cannot confirm successful embeddings.

Report missing keys, pending link changes and excluded or held records separately.
For the retrieval starter, `publish_allowed` requires at least one eligible key,
no missing keys and no link changes. An affirmative result still requires the
owner to verify the exact snapshot and sink commit. For a replay, request a
fresh comparison with committed links and updated vector inventory.

## Example

The synthetic retrieval starter reports these refresh counts.

```json
{
  "source_records": 7, "eligible_links": 6, "excluded_records": 1,
  "eligible_keys": 4, "missing_keys": 3,
  "links_to_add": 5, "links_to_remove": 4, "publish_allowed": false
}
```

Hold publication. Six links need four distinct keys, one already available and
three missing. Completing the five additions and four removals alone still
leaves three missing vectors. Conversely, filling the vectors alone leaves
pending changes to access and lookup.

On a reconciled replay, zero gaps and zero link changes can yield `publish_allowed`
true. If intake counted nine records and staging counted seven, ask the owner to
reconcile those two records and confirm the same snapshot was checked before
accepting the batch.
