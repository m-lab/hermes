# Running HERMES on a GCE VM

`bootstrap.sh` turns a fresh Ubuntu 24.04 VM into a pipeline host equivalent to
`hermes-ec2`. The VM itself is meant to be declared in
[`m-lab/terraform-support`](https://github.com/m-lab/terraform-support); this
directory only covers what runs on it. Deploys stay as they are on `hermes-ec2`
(pull, rebuild the image, the timers pick up `:latest`); re-running
`bootstrap.sh` with a new `HERMES_REF` does exactly that.

## What the VM must provide

| Requirement | Why |
|---|---|
| A persistent disk attached with device name **`hermes-data`** (~300 GB) | IPInfo snapshots (~850 MB/day), logs and the rewrite cursor. Kept off the boot disk so replacing the VM loses nothing. |
| A service account on the VM, `cloud-platform` scope | Replaces the user ADC key file `hermes-ec2` mounts into every container. |
| That service account: `roles/bigquery.jobUser` on `mlab-collaboration`, `roles/bigquery.dataEditor` on datasets `hermes_union` and `hermes`, read on the `measurement-lab` source tables | What the pipeline reads and writes. |
| `roles/secretmanager.secretAccessor` on secrets `hermes-ipinfo-token` and `hermes-hoiho-token` | Written to `/etc/hermes/hermes.env`. |
| `roles/secretmanager.secretAccessor` on secrets `hermes-ipinfo-writer-key-id` and `hermes-ipinfo-writer-secret` | Static key of IAM user `hermes-ipinfo-writer` (AWS 627275104670), written to `~/.aws/credentials` as `[ipinfo-writer]` for the daily IPInfo archive. |
| ≥ 32 GB RAM (e2-highmem-8 recommended) | The nightly container is capped at 28 GB. |

The service account is a new BigQuery principal, so it gets its own
`QueryUsagePerUserPerDay` allowance, and `quota_used.py` (which reads
`JOBS_BY_USER`) reports its usage, not a person's.

## Running it

```bash
sudo HERMES_REF=main ./bootstrap.sh                   # install, timers off
sudo HERMES_REF=main ENABLE_TIMERS=1 ./bootstrap.sh   # at cut-over only
```

Timers stay off by default because `hermes-ec2` runs the same nightly against the
same prod tables until cut-over; enable them here only after stopping them there.
