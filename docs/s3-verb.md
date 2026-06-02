# S3 verbs worth knowing

A reference for working with the SeaweedFS S3 gateway in this sandbox. You will
lean on these constantly once Iceberg starts writing data and metadata into
`warehouse` and you want to *see* what landed.

All commands run through the `awscli` compose service, which bakes in the
credentials, region, and endpoint:

```
docker compose run --rm awscli s3 ls s3://warehouse/ --recursive
```

The AWS CLI has two S3 command groups, and knowing when to reach for each
matters.

## Coming from GCP?

If your day-to-day is GCP, here is the Rosetta mapping from the `gsutil` /
`gcloud storage` commands you already know to their AWS CLI equivalents.

| What you would reach for on GCP    | AWS CLI equivalent here                          |
| ---------------------------------- | ------------------------------------------------ |
| `gsutil ls` / `gcloud storage ls`  | `aws s3 ls`                                       |
| `gsutil cp` / `gcloud storage cp`  | `aws s3 cp`                                        |
| `gsutil rsync` / `gcloud storage rsync` | `aws s3 sync`                                 |
| `gsutil rm`                        | `aws s3 rm`                                        |
| `gsutil mb` / `rb`                 | `aws s3 mb` / `rb`                                |
| `gsutil stat gs://b/obj`           | `aws s3api head-object --bucket b --key obj`       |
| `gsutil ls -L` (full metadata)     | `aws s3api list-objects-v2`                        |
| ADC / service-account JSON         | access key plus secret (plus `--endpoint-url`)    |
| `gs://bucket/...`                  | `s3://bucket/...`                                  |

## `aws s3`: the high-level, human-friendly group

Filesystem-like verbs.

- **`s3 ls`**: list. `s3 ls` alone lists buckets; `s3 ls s3://warehouse/` lists
  the top level; `s3 ls s3://warehouse/demo/ --recursive` walks the whole tree.
  This is your bread-and-butter for "what did Iceberg actually write?" You will
  watch `metadata/` and `data/` directories appear.
- **`s3 cp`**: copy, either direction. `s3 cp ./local.parquet s3://warehouse/raw/`
  to upload, or `s3 cp s3://warehouse/.../file.json ./` to pull a file down and
  inspect it. You will use the download direction to crack open an Iceberg
  metadata JSON or manifest.
- **`s3 mv`**: move (copy plus delete). Less common here, but handy.
- **`s3 rm`**: delete. `s3 rm s3://warehouse/path/file` for one object;
  `s3 rm s3://warehouse/demo/ --recursive` to wipe a prefix. Careful: recursive
  delete is exactly the kind of irreversible thing to double-check the path on
  before hitting enter.
- **`s3 sync`**: sync a local dir with a prefix, copying only what changed. Useful
  for bulk-loading a folder of source files into the bucket later.
- **`s3 mb` / `s3 rb`**: make and remove bucket. You have met `mb`; `rb` removes,
  with `--force` to remove a non-empty one.

## `aws s3api`: the low-level, one-call-per-API group

Maps one-to-one to S3 REST operations. More verbose, returns raw JSON. Reach for
it when `s3` hides something you need to *see*.

- **`s3api list-objects-v2 --bucket warehouse`**: like `ls`, but returns full JSON
  with sizes, ETags, last-modified, and storage class. When you are studying how
  Iceberg lays files out (file counts, sizes, the small-files problem before
  compaction), this detail is what you want.
- **`s3api head-object --bucket warehouse --key <path>`**: metadata for one object
  without downloading it: exact byte size, content-type, any custom metadata. Good
  for "how big is this manifest" without pulling it.
- **`s3api get-object --bucket warehouse --key <path> out.json`**: the explicit
  download form (`s3 cp` is friendlier, but this is the raw verb).
- **`s3api list-buckets`**: the raw bucket list.

## Why this matters for this sandbox

When you hit the Iceberg roundtrip (Step 12), the whole point is to verify the
table's bytes physically live in SeaweedFS. You will do something like
`s3 ls s3://warehouse/demo/events/ --recursive` and expect to see:

- a `metadata/` tree (the `vNNNNN.metadata.json` files, manifest lists, manifests)
- a `data/` tree (the Parquet files)

Being fluent in `ls --recursive`, `cp` to download, and `s3api head-object` for
sizes turns "I think it worked" into "I can see exactly what Iceberg wrote and
reason about it."

## Practical notes

- Every verb runs through the same tool:
  `docker compose run --rm awscli s3 ls s3://warehouse/ --recursive`, and so on.
  The env vars (endpoint, creds, region) carry through to every verb, including
  `s3api`.
- A few S3 features (some ACL, website, and policy operations) are quirky or
  unsupported on SeaweedFS, since it is S3-compatible, not S3-identical. The core
  object verbs above all work fine. If an exotic `s3api` call returns a strange
  error someday, suspect a compatibility gap rather than your command.
