"""
IPL-5: the internal APOGEE + BOSS release (schema astra_101, astra 1.0.1).

astra_101 started as a copy of astra_100 (the public, APOGEE-only DR21 release), so the APOGEE
pipeline results are already there and are not re-run here. BOSS spectra are already migrated
(v6_2_1), and no new spectra are expected, so there is no migration task either.

What each run does:
  - Spectrum products: mwmVisit/mwmStar for every source (APOGEE + BOSS), in batches. This also
    creates the BossCombinedSpectrum rows that the star-level BOSS pipelines run on, so those
    pipelines wait for it.
  - BOSS pipelines (BOSSNet, LineForest, Slam, MDwarfType), star- and visit-level, then their
    astraAll* summary files.
  - astraStar/astraVisit products for ASPCAP.
  - mwmTargets / mwmAllStar / mwmAllVisit, after the spectrum products.
  - Only on the DAG's first run: the astraAll* summary files for the APOGEE pipelines. Their
    results come from the copy and do not change here, so they are written once and never
    overwritten.

Every `astra srun` passes `--empty-exit-code 99`: with nothing left to process it exits 99, Airflow
marks the task skipped, and the products downstream of it are not rewritten. Once the backlog is
done, runs are essentially no-ops.

QA, at the very end of a run: once every other task has finished (whether it succeeded, failed or
was skipped), and only if the run rewrote at least one summary file, two one-node Slurm jobs run
scripts/validate_astra_summary_files.py (HTML reports) and scripts/plot_astra_summary_files.py
(plots), both into $MWM_ASTRA/<version>/validation/. Runs that rewrote nothing skip both.

The config (`~/.astra/astra.yml`) is shared with the DR21 DAG and now points at astra_101. Keep DR21
paused while this DAG is active.
"""

import os
import re
import sys
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator, ShortCircuitOperator
from airflow.utils.task_group import TaskGroup
from airflow.operators.empty import EmptyOperator
from airflow.models import DagRun
from airflow.utils.session import create_session

APREDS = "--apreds 1.6 --apreds dr17"
RUN2DS = "--run2ds v6_2_1"

# Cap on sdss-np nodes used by this DAG at once (across all active runs). This DAG has its own
# pool, separate from DR21's `sdss_np`, so the cap holds regardless of DR21. Create it first:
#   airflow pools set ipl5_np 4 "IPL5 sdss-np nodes (1 slot = 1 node)"
# Each sdss-np task uses pool_slots equal to its --nodes. Tasks that don't fit wait their turn.
SDSS_NP_POOL = "ipl5_np"

# mwm product creation ran at ~50k sources/hour/node in DR21 (OPENBLAS_NUM_THREADS=1, 16 procs),
# but ~20-25k/hour/node for astra_101 sources (most have BOSS spectra to coadd). 2M-source batches
# hit the 60 h limit: a few slow processes kept both nodes' pool slots for a day after the rest
# had finished. 1M per batch keeps each batch to about a day and shortens that tail.
MWM_NODES = 2
MWM_LIMIT = 1_000_000
# astraStar ASPCAP is limited by reading the 1.0.0 FERRE output files over NFS (~1.6 GB/s per node,
# ~5k sources/hour; 16 and 48 processes per node gave the same rate). A second node adds its own
# NFS client: 2 nodes x 24 procs measured ~16k sources/hour (200k in 12.5 h, 2026-12-22). The batch
# is sized to finish inside a day (~22 h) so it doesn't hold daily runs open.
ASTRA_STAR_NODES = 2
ASTRA_STAR_PROCS = 24
ASTRA_STAR_LIMIT = 350_000
SLAM_NODES = 1

# BOSSNet (PyTorch) and LineForest (TensorFlow) run many processes per node. Left alone, each
# process starts one thread per core: on 2026-12-11 BOSSNet ran ~2,000 threads on 128 cores and
# managed ~2.8k visits/hour. Pin each process to one thread.
ONE_THREAD = "OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1"
# 64 processes per job all sending their first (large) query at once exhausted Postgres shared
# memory and killed ~half of them at startup. 32 per job halves that load.
BOSS_PROCS = 32
# MDwarfType runs a pool of 4 workers inside each process, so 16 processes is ~80 workers per node.
# With no --procs, one process had to queue all 9.6M visits before collecting any result.
MDWARF_PROCS = 16
SNOW_WHITE_PROCS = 8
# BOSSNet gets the first free pool slot: Airflow starts the highest priority_weight first.
BOSSNET_PRIORITY = 10

SKIP_IF_EMPTY = "--empty-exit-code 99"
# Star-level BOSS pipelines run after mwm (which makes the BossCombinedSpectrum rows), whatever
# mwm's outcome: success, skipped (nothing left to do), or failed. A batch that hits its Slurm time
# limit is marked failed but its products are saved, and every step only processes what is new, so
# the pipelines should still run on the combined spectra that exist. With "none_failed", the
# 2026-12-11 mwm timeout left ~790k sources' combined spectra unprocessed.
AFTER_MWM = "all_done"


# QA scripts live in the repository this file is symlinked from; run them with the interpreter that
# parses this DAG (the astra venv, which also provides airflow).
SCRIPTS_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.realpath(__file__))), "scripts")
QA_SRUN = 'srun --nodes=1 --ntasks=1 --account=sdss-np --partition=sdss-np --mem=0 --time="12:00:00"'
# Tasks that (re)write a summary file: astraAll* products and mwmTargets/mwmAllStar/mwmAllVisit.
SUMMARY_TASK = re.compile(r"(\.create_all_(star|visit)_product$|^SummarySpectrumProducts\.|^ApogeeSummaryProducts\.)")


def summary_files_rewritten(**context):
    """True if any task in this run that writes a summary file succeeded."""
    succeeded = context["dag_run"].get_task_instances(state="success")
    rewritten = sorted(ti.task_id for ti in succeeded if SUMMARY_TASK.search(ti.task_id))
    print(f"Summary-file tasks that succeeded in this run: {rewritten or 'none'}")
    return bool(rewritten)


def is_first_run(**context):
    with create_session() as session:
        past_runs = session.query(DagRun).filter(
            DagRun.dag_id == context["dag"].dag_id,
            DagRun.run_id != context["run_id"],
        ).count()
    return ["first_run", "begin"] if past_runs == 0 else ["begin"]


def pipeline_with_summary(task_id, command, product, **kwargs):
    """A pipeline task followed by its astraAll* summary file (skipped when the pipeline has nothing new)."""
    run = BashOperator(task_id=task_id, bash_command=command, **kwargs)
    level = "visit" if task_id == "visit" else "star"
    run >> BashOperator(task_id=f"create_all_{level}_product", bash_command=f"astra create {product} --overwrite")
    return run


with DAG(
    "IPL5",
    start_date=datetime(2026, 12, 11),
    schedule="0 12 * * *", # 8 am ET
    # Runs can overlap, but no task runs in more than one run at a time, so the
    # incremental pipelines never process the same spectra twice or clobber the same file.
    # 3, not 2: long tasks (astraStar's 48 h jobs, star pipelines queued behind them) kept the
    # two open runs from finishing, so no new run (and no new mwm batch) could start.
    max_active_runs=3,
    dagrun_timeout=timedelta(days=7),
    catchup=False,
    is_paused_upon_creation=True,
    default_args={"max_active_tis_per_dag": 1},
) as dag:

    check_first_run = BranchPythonOperator(task_id="check_first_run", python_callable=is_first_run)
    first_run = EmptyOperator(task_id="first_run")
    begin = EmptyOperator(task_id="begin")

    # APOGEE pipeline summary files: written once, on the first run. No --overwrite, so if a file
    # already exists the task fails rather than silently replacing it.
    with TaskGroup(group_id="ApogeeSummaryProducts") as apogee_summary_products:
        for product in (
            "astraAllStarAPOGEENet",
            "astraAllVisitAPOGEENet",
            "astraAllStarASPCAP",
            "astraAllStarAstroNN",
            "astraAllVisitAstroNN",
            "astraAllStarAstroNNDist",
        ):
            BashOperator(task_id=product, bash_command=f"astra create {product}")

    with TaskGroup(group_id="SpectrumProducts") as spectrum_products:
        mwm = BashOperator(
            task_id="mwmVisit_mwmStar",
            bash_command=f'OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 astra srun astra.products.mwm.create_mwmVisit_and_mwmStar_products {APREDS} {RUN2DS} --limit {MWM_LIMIT} --nodes {MWM_NODES} --procs 16 --mem 0 {SKIP_IF_EMPTY} --time="60:00:00"',
            pool=SDSS_NP_POOL,
            pool_slots=MWM_NODES,
        )

    # mwmAllStar/mwmAllVisit read the combined and rest-frame spectra that the mwm task creates,
    # so they are rebuilt after it, and skipped (not rewritten) when it had nothing to do.
    with TaskGroup(group_id="SummarySpectrumProducts") as summary_spectrum_products:
        BashOperator(task_id="mwmTargets", bash_command="astra create mwmTargets --overwrite")
        BashOperator(task_id="mwmAllVisit", bash_command="astra create mwmAllVisit --overwrite")
        BashOperator(task_id="mwmAllStar", bash_command="astra create mwmAllStar --overwrite")

    with TaskGroup(group_id="ASPCAP") as aspcap:
        # Incremental: only sources without an up-to-date astraStarASPCAP product.
        BashOperator(
            task_id="create_astra_star_product",
            bash_command=f'OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 astra srun astra.products.pipeline.create_astraStar_and_astraVisit_products --pipeline ASPCAP --limit {ASTRA_STAR_LIMIT} --nodes {ASTRA_STAR_NODES} --procs {ASTRA_STAR_PROCS} --mem 0 {SKIP_IF_EMPTY} --time="24:00:00"',
            pool=SDSS_NP_POOL,
            pool_slots=ASTRA_STAR_NODES,
        )

    with TaskGroup(group_id="BOSSNet") as bossnet:
        bossnet_star = pipeline_with_summary(
            "star",
            f'{ONE_THREAD} astra srun bossnet BossCombinedSpectrum --nodes 1 --procs {BOSS_PROCS} {SKIP_IF_EMPTY} --time="48:00:00"',
            "astraAllStarBOSSNet",
            pool=SDSS_NP_POOL, trigger_rule=AFTER_MWM, priority_weight=BOSSNET_PRIORITY,
        )
        pipeline_with_summary(
            "visit",
            f'{ONE_THREAD} astra srun bossnet boss.BossVisitSpectrum --nodes 1 --procs {BOSS_PROCS} {SKIP_IF_EMPTY} --time="48:00:00"',
            "astraAllVisitBOSSNet",
            pool=SDSS_NP_POOL, priority_weight=BOSSNET_PRIORITY,
        )

    with TaskGroup(group_id="LineForest") as lineforest:
        lineforest_star = pipeline_with_summary(
            "star",
            f'{ONE_THREAD} astra srun line_forest BossCombinedSpectrum --nodes 1 --procs {BOSS_PROCS} {SKIP_IF_EMPTY} --time="48:00:00"',
            "astraAllStarLineForest",
            pool=SDSS_NP_POOL, trigger_rule=AFTER_MWM,
        )
        pipeline_with_summary(
            "visit",
            f'{ONE_THREAD} astra srun line_forest boss.BossVisitSpectrum --nodes 1 --procs {BOSS_PROCS} {SKIP_IF_EMPTY} --time="48:00:00"',
            "astraAllVisitLineForest",
            pool=SDSS_NP_POOL,
        )

    with TaskGroup(group_id="Slam") as slam:
        # One process per node; Slam parallelises over all the node's cores itself.
        slam_star = pipeline_with_summary(
            "star",
            f'astra srun slam BossCombinedSpectrum --nodes {SLAM_NODES} --mem 0 {SKIP_IF_EMPTY} --time="48:00:00"',
            "astraAllStarSlam",
            pool=SDSS_NP_POOL, pool_slots=SLAM_NODES, trigger_rule=AFTER_MWM,
        )

    with TaskGroup(group_id="MDwarfType") as mdwarftype:
        mdwarftype_star = pipeline_with_summary(
            "star",
            f'{ONE_THREAD} astra srun mdwarftype BossCombinedSpectrum --nodes 1 --procs {MDWARF_PROCS} --mem 0 {SKIP_IF_EMPTY} --time="48:00:00"',
            "astraAllStarMDwarfType",
            pool=SDSS_NP_POOL, trigger_rule=AFTER_MWM,
        )
        pipeline_with_summary(
            "visit",
            f'{ONE_THREAD} astra srun mdwarftype boss.BossVisitSpectrum --nodes 1 --procs {MDWARF_PROCS} --mem 0 {SKIP_IF_EMPTY} --time="48:00:00"',
            "astraAllVisitMDwarfType",
            pool=SDSS_NP_POOL,
        )

    # SnowWhite classifies the mwm_wd combined spectra and fits the DA types (DR20: 56k classified, 33k fitted,
    # ~2.5 s each). The filter writes a flag_not_mwm_wd row for everything else first, so the srun only sees WDs.
    with TaskGroup(group_id="SnowWhite") as snowwhite:
        snow_white_filter = BashOperator(
            task_id="star_filter",
            bash_command="astra run astra.pipelines.snow_white.snow_white_filter BossCombinedSpectrum",
            trigger_rule=AFTER_MWM,
        )
        snow_white_filter >> pipeline_with_summary(
            "star",
            f'{ONE_THREAD} astra srun snow_white BossCombinedSpectrum --nodes 1 --procs {SNOW_WHITE_PROCS} --mem 0 {SKIP_IF_EMPTY} --time="48:00:00"',
            "astraAllStarSnowWhite",
            pool=SDSS_NP_POOL,
        ) >> BashOperator(
            # DR20 (0.8.1) made astraStar files for SnowWhite only (~30k); the other BOSS
            # pipelines only get astraAll* summary files.
            task_id="create_astra_star_product",
            bash_command=f'{ONE_THREAD} astra srun astra.products.pipeline.create_astraStar_and_astraVisit_products --pipeline SnowWhite --nodes 1 --procs 16 --mem 0 {SKIP_IF_EMPTY} --time="48:00:00"',
            pool=SDSS_NP_POOL,
            trigger_rule="none_failed",
        )

    # CORV reads SnowWhite classifications, so it must run after SnowWhite. A visit with no classification
    # gets a "no WD classification" row, which counts as processed and would never be refitted.
    # none_failed: if SnowWhite fails, CORV doesn't run. CORV runs its own 32-worker process pool.
    with TaskGroup(group_id="CORV") as corv:
        pipeline_with_summary(
            "visit",
            f'{ONE_THREAD} astra srun corv --nodes 1 --mem 0 {SKIP_IF_EMPTY} --time="48:00:00"',
            "astraAllVisitCorv",
            pool=SDSS_NP_POOL,
            trigger_rule="none_failed",
        )

    check_first_run >> (first_run, begin)
    first_run >> apogee_summary_products

    begin >> (spectrum_products, aspcap, bossnet, lineforest, mdwarftype)
    mwm >> summary_spectrum_products
    mwm >> (bossnet_star, lineforest_star, slam_star, mdwarftype_star)
    mwm >> snowwhite >> corv

    # QA goes last. Keep this block at the end: it hangs off every task that has nothing downstream.
    leaves = [task for task in dag.tasks if not task.downstream_list]
    run_done = EmptyOperator(task_id="run_done", trigger_rule="all_done")
    qa_needed = ShortCircuitOperator(task_id="summary_files_rewritten", python_callable=summary_files_rewritten)
    with TaskGroup(group_id="QA") as qa:
        BashOperator(
            task_id="validate_summary_files",
            bash_command=f"{QA_SRUN} --job-name=ipl5_qa_validate {sys.executable} {SCRIPTS_DIR}/validate_astra_summary_files.py",
            pool=SDSS_NP_POOL,
        )
        BashOperator(
            task_id="plot_summary_files",
            bash_command=f"{QA_SRUN} --job-name=ipl5_qa_plots {sys.executable} {SCRIPTS_DIR}/plot_astra_summary_files.py --processes 4",
            pool=SDSS_NP_POOL,
        )
    leaves >> run_done >> qa_needed >> qa
