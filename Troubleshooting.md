# Troubleshooting & Migration

---

## Common Issues

### "Task needs > memory_limit"

A single task is larger than the per-worker memory allocation. Options:

Use fewer, fatter workers:

```python
client, cluster, _ = setup_dask_client("cpu", max_workers=1, reserve_mem_gb=60)
```

Reduce chunk sizes to target 256–512 MiB per chunk:

```python
ds = ds.chunk({"time": 120, "y": 256, "x": 256})
```

Or increase available memory by lowering `reserve_mem_gb`:

```python
config = DaskSetupConfig(reserve_mem_gb=20.0)
client, cluster, _ = setup_dask_client(config=config)
```

You can also let `recommend_chunks()` calculate a safe size automatically:

```python
from dask_setup import recommend_chunks
chunks = recommend_chunks(ds, client, verbose=True)
ds = ds.chunk(chunks)
```

---

### Dashboard unreachable

The dashboard runs on a random port inside the compute job. Use the SSH tunnel printed at startup:

```bash
ssh -N -L 8787:<COMPUTE_HOST>:<PORT> gadi.nci.org.au
```

Then open `http://localhost:8787` in your browser. If you're in an interactive PBS job, `<COMPUTE_HOST>` is the compute node hostname (not the login node). The dashboard URL and tunnel command are printed each time `setup_dask_client()` is called with `dashboard=True`.

If you need a fixed port rather than a random one:

```python
config = DaskSetupConfig(dashboard_port=8787)
client, cluster, _ = setup_dask_client(config=config)
```

---

### Shared filesystem thrashing / slow spill

Check that spill files are going to `$PBS_JOBFS` and not to a shared filesystem. The startup log prints the chosen temp directory:

```
[setup_dask_client] temp/spill dir: /jobfs/local/<jobid>/pbs/dask-<pid>/
```

If the path shows `/scratch`, `/home`, or similar, `$PBS_JOBFS` is not set in your job environment. Verify your PBS script requests jobfs:

```bash
#PBS -l jobfs=200gb
```

On SLURM systems, the temp dir falls back to `$TMPDIR`, then `/tmp`. Configure `TMPDIR` in your job script to point to fast local storage if `$PBS_JOBFS` is not available.

---

### OOM (Out of Memory) crashes

In order of likelihood: oversized chunks, insufficient `reserve_mem_gb`, job memory underallocation.

Lower the memory threshold to start spilling earlier:

```python
config = DaskSetupConfig(memory_target=0.6, memory_spill=0.75)
client, cluster, _ = setup_dask_client(config=config)
```

Enable adaptive memory tuning to auto-tighten thresholds after startup:

```python
client, cluster, _ = setup_dask_client("cpu", adaptive_memory=True)
```

Or increase the job's memory allocation in your PBS/SLURM script and reduce `reserve_mem_gb` to give Dask more headroom.

---

### Workers fail to start

On some HPC systems, worker processes are killed by the scheduler if they appear to use too many resources at startup. Try capping the worker count:

```python
client, cluster, _ = setup_dask_client("cpu", max_workers=4)
```

Or switch to `workload_type="io"` which uses a single process with threads (no process-startup penalty):

```python
client, cluster, _ = setup_dask_client("io")
```

---

### `reserve_mem_gb` too high on a small machine

The smart default (20% of RAM, clamped to 4–50 GiB) is tuned for large HPC nodes. On a laptop or small VM, set a lower value explicitly:

```python
client, cluster, _ = setup_dask_client("cpu", reserve_mem_gb=4.0)
# or use the development profile:
client, cluster, _ = setup_dask_client(profile="development")
```

---

### Resource detection failure

If `$NCPUS`, `$PBS_MEM`, and `psutil` all fail, an error is raised. Set `fallback_on_detection_failure=True` to use a conservative 2-core, 8 GiB default instead:

```python
client, cluster, _ = setup_dask_client(
    "cpu",
    fallback_on_detection_failure=True,
)
```

---

## Multi-Node Issues (v2.0)

### `ImportError: dask-jobqueue is required for multi-node clusters`

Multi-node PBS/SLURM support requires `dask-jobqueue`:

```bash
pip install dask-jobqueue
```

The import is deferred — `from dask_setup import MultiNodeConfig` works without it; the error is raised only when `setup_pbs_cluster()` or `setup_slurm_cluster()` is called.

---

### Jobs submitted but workers never connect

On PBS, check that `$PBS_JOBID` is set in the submitted worker jobs. Verify network connectivity between the scheduler node and compute nodes. Add a `scheduler_options={"host": "<your-ip>"}` entry to `MultiNodeConfig` if the scheduler binds to the wrong interface.

Also check that `dask-jobqueue` is available in the compute-node environment — add the appropriate module load or conda activation to `env_extra`:

```python
cfg = MultiNodeConfig(
    workers_per_node=4,
    cores_per_worker=12,
    mem_per_worker_gb=32.0,
    walltime="04:00:00",
    env_extra=["module load python3", "source activate myenv"],
)
```

---

### Multi-node shared temp directory issues

`$PBS_JOBFS` is per-node and not visible to other nodes. Use `SharedTempDir` backed by Lustre/GPFS for stores that must be visible cluster-wide:

```python
from dask_setup import MultiNodeConfig

cfg = MultiNodeConfig(
    workers_per_node=4,
    cores_per_worker=12,
    mem_per_worker_gb=32.0,
    walltime="04:00:00",
    shared_tmp_dir="/scratch/project/tmp",  # Lustre path
)
```

See the [Multi-Node](Multi-Node) page for full `SharedTempDir` documentation.

---

### GPU workers not detecting GPUs

`dask_setup` detects GPUs from `CUDA_VISIBLE_DEVICES` first, then CuPy. For multi-node GPU jobs, ensure `CUDA_VISIBLE_DEVICES` is set correctly inside each submitted job by adding it to `env_extra`:

```python
cfg = MultiNodeConfig(
    workload_type="gpu",
    workers_per_node=4,
    cores_per_worker=6,
    mem_per_worker_gb=32.0,
    walltime="02:00:00",
    queue="gpuvolta",
    job_extra_directives=["-l ngpus=4"],
    env_extra=["export CUDA_VISIBLE_DEVICES=0,1,2,3"],
)
```

---

## PBS Job Template

```bash
#!/bin/bash
#PBS -q normalsr
#PBS -l ncpus=104
#PBS -l mem=300gb
#PBS -l jobfs=200gb
#PBS -l walltime=12:00:00
#PBS -l storage=gdata/hh5+gdata/gb02
#PBS -l wd

module use /g/data/hh5/public/modules/
module load conda_concept/analysis3-unstable

python your_script.py
```

`setup_dask_client()` reads `$PBS_JOBFS`, `$NCPUS`, and `$PBS_MEM` automatically. You do not need to set `TMPDIR` manually.

---

## Optimal Chunk Sizes

Target 256–512 MiB per chunk. Use `recommend_chunks()` to get a cluster-aware starting point:

```python
from dask_setup import recommend_chunks
chunks = recommend_chunks(ds, client, verbose=True)
ds = ds.chunk(chunks)
```

For storage-format-aware recommendations (Zarr, NetCDF, Kerchunk, Parquet), see [IO-Optimization](IO-Optimization).

---

## Migration Guide

### From v1.x to v2.0

The original `setup_dask_client()` positional API is fully backward compatible:

```python
# These still work exactly as before
client, cluster, dask_tmp = setup_dask_client("cpu")
client, cluster, dask_tmp = setup_dask_client("cpu", max_workers=8, reserve_mem_gb=60)
```

New capabilities available from v2.0:

```python
from dask_setup import setup_dask_client, DaskSetupConfig

# Named profile
client, cluster, dask_tmp = setup_dask_client(profile="climate_analysis")

# Full config object — most explicit option
config = DaskSetupConfig(
    workload_type="cpu",
    max_workers=8,
    reserve_mem_gb=60.0,
    spill_compression="lz4",
    suggest_chunks=True,
    io_format="zarr",
)
client, cluster, dask_tmp = setup_dask_client(config=config)

# Multi-node
from dask_setup import MultiNodeConfig
client, cluster, shared_tmp = setup_dask_client(
    mode="pbs",
    multi_node_config=MultiNodeConfig(
        workers_per_node=4,
        cores_per_worker=12,
        mem_per_worker_gb=32.0,
        walltime="04:00:00",
    ),
)
```

### What changed between versions

**v2.0** — Multi-node PBS/SLURM support (`MultiNodeConfig`, `setup_pbs_cluster`, `setup_slurm_cluster`), GPU topology (`workload_type="gpu"`), `mode=` parameter on `setup_dask_client`, `dask-setup submit` CLI.

**v1.8** — Performance benchmarking (`benchmark_config`, `scaling_analysis`, `chunk_impact`, `run_synthetic_benchmark`, `dask-setup benchmark` CLI).

**v1.7** — Profile ecosystem: inheritance (`based_on:`), site-wide profiles (`/etc/dask_setup/profiles/`), profile versioning, URL import, JSON Schema.

**v1.6** — Zarr v3 + sharding, Kerchunk/VirtualiZarr, Parquet/Arrow recommendations, blosc2 codecs.

**v1.5** — Auto workload inference (`workload_type="auto"`), adaptive memory tuning (`adaptive_memory=True`), profile auto-selection (`profile="auto"`).

**v1.4** — Cluster summary on close, `cluster_report()`, Jupyter dashboard links.

**v1.3** — Jupyter/IPython detection, graceful `fallback_on_detection_failure`.

**v1.2** — `rechunk_dataset()`, `validate_chunks()`, dataset-aware setup.

**v1.1** — Context manager (`DaskClientContext`), structured logging, smart `reserve_mem_gb` default.
