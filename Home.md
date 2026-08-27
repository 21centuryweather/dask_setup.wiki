# dask_setup Wiki

HPC-tuned Dask helpers for single-node and multi-node runs on NCI Gadi and other PBS/SLURM systems.

---

## Quick Start

```python
from dask_setup import setup_dask_client

client, cluster, dask_tmp = setup_dask_client(mode="interactive", workload_type="cpu")   # heavy compute
client, cluster, dask_tmp = setup_dask_client(mode="interactive", workload_type="io")    # heavy file I/O
client, cluster, dask_tmp = setup_dask_client(mode="interactive", workload_type="mixed") # both
```

`dask_tmp` is the spill/temp directory (`$PBS_JOBFS` when available). Pass it to Rechunker, Zarr, or anywhere you want fast local I/O.

### With a config object

```python
from dask_setup import setup_dask_client, DaskSetupConfig

config = DaskSetupConfig(
    workload_type="cpu",
    max_workers=8,
    reserve_mem_gb=32.0,
    spill_compression="lz4",
)
client, cluster, dask_tmp = setup_dask_client(config=config)
```

### Context manager

```python
from dask_setup import DaskClientContext

with DaskClientContext("cpu") as (client, cluster, dask_tmp):
    result = ds.mean().compute()
# cluster is closed automatically
```

### Multi-node (v2.0)

```python
from dask_setup import setup_dask_client, MultiNodeConfig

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

---

## Workload Types

| Type | Topology | Best for |
|------|----------|----------|
| `"cpu"` | Many processes, 1 thread each | NumPy/Numba math, xarray reductions |
| `"io"` | 1 process, 8–16 threads | Opening many NetCDF/Zarr files concurrently |
| `"mixed"` | Processes with 2 threads each | Pipelines that both read and compute |
| `"gpu"` | 1 process per GPU, up to 8 threads | CuPy/RAPIDS CUDA workloads |
| `"auto"` | Inferred from dataset | Let `dask_setup` decide based on your data |

---

## Wiki Pages

| Page | What's covered |
|------|----------------|
| [Configuration](Configuration) | `DaskSetupConfig`, profiles, site-wide profiles, profile inheritance, CLI, JSON Schema |
| [Multi-Node](Multi-Node) | `MultiNodeConfig`, PBS/SLURM cluster setup, GPU topology, shared temp dirs, `dask-setup submit` |
| [IO-Optimization](IO-Optimization) | `recommend_chunks`, `recommend_io_chunks`, Zarr v3, Kerchunk, Parquet/Arrow, storage-aware chunking |
| [Benchmarking](Benchmarking) | `benchmark_config`, `scaling_analysis`, `chunk_impact`, `dask-setup benchmark` |
| [Internals](Internals) | Resource detection, topology decisions, temp/spill routing, module layout |
| [Troubleshooting](Troubleshooting) | Common errors, OOM, spill issues, migration from older versions |

---

## Installation

```bash
pip install dask-setup
```

For multi-node PBS/SLURM support:

```bash
pip install dask-setup dask-jobqueue
```

For GPU workloads (CuPy auto-detection):

```bash
pip install dask-setup cupy-cuda12x   # match your CUDA version
```

---

## Version History

| Version | Highlights |
|---------|-----------|
| **2.2** | Correctness release — explicit arguments and `profile=`/`config=` now reach the cluster, multi-node worker sizing, live memory tuning, real spill/peak-memory reporting, working log configuration |
| **2.1** | Bug fixes — PBS memory detection, false OOM warnings, native rechunk fallback, `mode="interactive"` |
| **2.0** | Multi-node PBS/SLURM (`MultiNodeConfig`, `setup_pbs_cluster`, `setup_slurm_cluster`), GPU topology, `dask-setup submit` |
| **1.8** | Performance benchmarking (`benchmark_config`, `scaling_analysis`, `chunk_impact`, `dask-setup benchmark`) |
| **1.7** | Profile ecosystem — inheritance (`based_on:`), site-wide profiles, versioning, URL import, JSON Schema |
| **1.6** | Zarr v3 + sharding, Kerchunk/VirtualiZarr, Parquet/Arrow recommendations, blosc2 codecs |
| **1.5** | Auto workload inference, adaptive memory tuning, worker health callbacks, profile auto-selection |
| **1.4** | Cluster summary on close, `cluster_report()`, Jupyter dashboard links |
| **1.3** | Jupyter/IPython detection, graceful fallback on resource detection failure |
| **1.2** | `rechunk_dataset()`, `validate_chunks()`, dataset-aware setup |
| **1.1** | Context manager, structured logging, `py.typed` (the smart `reserve_mem_gb` default was written here but not wired up until 2.2) |

Full details in [CHANGELOG.md](https://github.com/21centuryweather/dask_setup/blob/main/CHANGELOG.md).
