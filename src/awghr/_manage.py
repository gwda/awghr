# SPDX-FileCopyrightText: 2024 Karl Wette
#
# SPDX-License-Identifier: MIT

"""Manage workflow jobs."""

import argparse
import asyncio
import json
import math
import os
import re
import shlex
import signal
import subprocess
import sys
import time
from collections import defaultdict
from contextlib import redirect_stdout
from datetime import datetime, timedelta
from pathlib import Path
from textwrap import dedent

from pint import Quantity
from tqdm import tqdm
from tqdm.asyncio import tqdm_asyncio

from ._util import LOGGER, DictCache, write_atomic


def positive_int(value):
    value = int(value)
    if value <= 0:
        msg = f"'{value}' is not a positive integer"
        raise argparse.ArgumentTypeError(msg)
    return value


def quantity_with_unit(unit, unit_desc):
    def _quantity_magnitude(value):
        try:
            return int(math.ceil(Quantity(value).to(unit).magnitude))
        except Exception:
            msg = f"'{value}' is not a value with units of {unit_desc}"
            raise argparse.ArgumentTypeError(msg)

    return _quantity_magnitude


def format_quantity(qty):
    return format(qty.to_compact(), "0.1f~")


def format_time_quantity(qty):
    return str(timedelta(seconds=qty.to("sec").magnitude))


async def read_job_file(
    filepath,
    *,
    last_n_lines,
    filetext_if_not_exist,
    filetext_if_error,
    semaphore,
    timeout,
):

    # Reading job files on cluster file systems may be impacted by servers
    # falling over, being I/O overloaded, etc. This could result in any process
    # trying to access files ending up in an unkillable D state. To try to avoid
    # this, this function runs a shell script which acquries all the job file
    # information needed: file existence, modification time, and contents. Since
    # the script is run in a child process, if it does end up in a D state, the
    # parent process can at worst abandon the child process and continue.

    async with semaphore:

        try:

            filetext_if_error = filetext_if_error.format(filepath=filepath)

            # Build shell script
            script = dedent("""
                if test -r '{filepath}'; then
                    ( stat -c %Y '{filepath}' || echo 0 ) 2>/dev/null
                    {cat_cmd} '{filepath}'
                else
                    echo -1
                fi
                """).format(
                filepath=filepath,
                cat_cmd=f"tail -n {last_n_lines}" if last_n_lines > 0 else "cat",
            )

            # Run shell script
            proc = await asyncio.create_subprocess_shell(
                script,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                stdout, stderr = await asyncio.wait_for(
                    proc.communicate(), timeout=timeout
                )
            except asyncio.TimeoutError:  # pragma: no cover
                try:
                    proc.kill()
                    await proc.communicate()
                except Exception:
                    pass
                return filetext_if_error, None
            finally:
                if proc.returncode is None:  # pragma: no cover
                    proc.terminate()
                    await proc.wait()
            if proc.returncode != 0:  # pragma: no cover
                return filetext_if_error, None

            # Parse shell script output
            filemtime_text, filetext = stdout.decode().split("\n", maxsplit=1)
            filemtime_int = int(filemtime_text.strip())
            if filemtime_int < 0:
                return filetext_if_not_exist, None
            filemtime = datetime.fromtimestamp(filemtime_int)
            filetext = filetext.strip()

            return filetext, filemtime

        except asyncio.CancelledError:  # pragma: no cover

            # If cancelled, disable Ctrl+C to ensure graceful cleanup
            signal.signal(signal.SIGINT, signal.SIG_IGN)

            raise


async def read_job_files(
    desc,
    filepaths,
    *,
    last_n_lines,
    filetext_if_not_exist,
    filetext_if_error,
    concurrent,
    timeout,
):

    # Limit number of concurrent job file reading tasks
    job_files_semaphore = asyncio.Semaphore(concurrent)

    job_file_tasks = []
    try:

        # Build list of tasks
        for filepath in filepaths:
            job_file_tasks.append(
                asyncio.create_task(
                    read_job_file(
                        filepath,
                        last_n_lines=last_n_lines,
                        filetext_if_not_exist=filetext_if_not_exist,
                        filetext_if_error=filetext_if_error,
                        semaphore=job_files_semaphore,
                        timeout=timeout,
                    )
                )
            )

        # Run tasks concurrently
        job_file_results = await tqdm_asyncio.gather(
            *job_file_tasks, desc=f"Reading {desc} ", disable=None, leave=False
        )

    except asyncio.CancelledError:  # pragma: no cover

        # Cancel tasks
        for task in job_file_tasks:
            task.cancel()

        raise

    return dict(zip(filepaths, job_file_results))


def manage_jobs(args, workdir, cache):

    # Check for workflows
    baseworkflowdir = workdir / "workflows"
    if baseworkflowdir.is_dir():
        workflowdirs = [
            wflowdir for wflowdir in baseworkflowdir.iterdir() if wflowdir.is_dir()
        ]
    else:
        workflowdirs = []
    if not workflowdirs:
        LOGGER.warning("found no workflows in '%s'", workdir)
        return 1

    # Load workflow descriptions, map job directories to job and workflow
    jobs_from_dir = {}
    workflows = {}
    for wflowdir in workflowdirs:
        workflow_file = wflowdir / "source" / "workflow.json"
        workflows[workflow_file] = json.load(workflow_file.open("r"))
        for job in workflows[workflow_file]["jobs"].values():
            jobs_from_dir[Path(job["dir"])] = dict(job=job, wflowdir=wflowdir)

    # By default, do not show individual jobs
    show_jobs = False

    # If user gave an argument to print job information, show jobs
    if (
        args.job_dir
        or args.resources
        or args.files
        or args.output
        or args.error
        or args.usage
    ):
        show_jobs = True

    # If user gave an argument to modify jobs, do not show jobs
    modify_jobs = False
    if args.any_resource_args or args.add_batchopt or args.force_rerun:
        modify_jobs = True
        show_jobs = False

    # Get list of jobs to examine
    job_dirs = set()
    job_state_counts = defaultdict(int)
    job_workflow_dirs = {}
    for wflowdir in workflowdirs:

        # Read workflow state
        workstatefile = wflowdir / "state"
        if workstatefile.is_file():
            workstate = workstatefile.read_text().strip()
        else:
            workstate = None
        if workstate == "SUCCESS" and not show_jobs and not modify_jobs:

            # Just count number of successful jobs
            use_job_list_file = wflowdir / "all_jobs"
            successful_jobs = use_job_list_file.read_text().split()
            job_state_counts["SUCCESS"] += len(successful_jobs)

        else:

            # If only showing failed jobs, use failed jobs list if possible
            failed_job_list_file = wflowdir / "failed_jobs"
            if (
                args.state is not None
                and re.fullmatch(args.state, "FAILED") is not None
                and failed_job_list_file.is_file()
            ):
                use_job_list_file = failed_job_list_file
            else:
                # Otherwise use full jobs list
                use_job_list_file = wflowdir / "all_jobs"

            # Update list of jobs
            job_dirs_from_list = [
                Path(line) for line in use_job_list_file.read_text().split()
            ]
            job_dirs.update(job_dirs_from_list)
            job_workflow_dirs.update(dict.fromkeys(job_dirs_from_list, str(wflowdir)))

    # Get which job states to read
    if "state" not in cache:
        cache["state"] = {}
    job_state_filepaths = [
        job_dir / "job_state" for job_dir in job_dirs if job_dir not in cache["state"]
    ]

    # Read job states
    job_state_files = asyncio.run(
        read_job_files(
            "job states",
            job_state_filepaths,
            last_n_lines=0,
            filetext_if_not_exist="PENDING",
            filetext_if_error="FAILED/could not read job state",
            concurrent=args.concurrent,
            timeout=args.timeout,
        )
    )

    # Process job states
    job_state_cache = {}
    job_state_last_modified_cache = {}
    for job_dir in job_dirs:

        # Get job state
        try:
            job_state = cache["state"][job_dir]
            job_state_mtime = None
        except KeyError:
            job_state_file = job_dir / "job_state"
            job_state, job_state_mtime = job_state_files[job_state_file]
        job_state_counts[job_state] += 1

        # Add job state to temporary cache; for successful jobs, add to persistent cache
        job_state_cache[job_dir] = job_state
        if job_state_mtime is not None:
            job_state_last_modified_cache[job_dir] = job_state_mtime
        if job_state == "SUCCESS":
            cache["state"][job_dir] = job_state

    # Filter jobs by state
    if args.state is not None:
        if args.state != "all":
            job_dirs = [
                job_dir
                for job_dir in job_dirs
                if re.fullmatch(args.state, job_state_cache[job_dir])
            ]

    # Cache job arguments and their string representation
    # - Formatted so that it can be used as a filter to --filter
    if "args" not in cache or "args_str" not in cache:
        cache["args"] = {}
        cache["args_str"] = {}
    for job_dir in job_dirs:
        if job_dir not in cache["args"]:
            job_args = jobs_from_dir[job_dir]["job"]["args"]
            cache["args"][job_dir] = job_args
            job_args_repr = sorted([(k, repr(v)) for k, v in job_args.items()])
            job_args_str_unquoted = " and ".join(
                ["{}=={}".format(k, vs) for k, vs in job_args_repr]
            )
            if '"' not in job_args_str_unquoted:
                job_args_str_unquoted = job_args_str_unquoted.replace("'", '"')
            job_args_str = shlex.quote(job_args_str_unquoted)
            cache["args_str"][job_dir] = job_args_str

    if args.filter_expr:

        # Compile filter
        filter_code = compile(args.filter_expr, "--filter", "eval")

        # Default unrecognised names to None
        default_args = dict.fromkeys(filter_code.co_names, None)

        # Filter jobs by arguments
        job_dirs = [
            job_dir
            for job_dir in job_dirs
            if eval(
                filter_code,
                {"__builtins__": {}},
                {**default_args, **cache["args"][job_dir]},
            )
        ]

    # Get which job batch IDs to read
    if "batchID" not in cache:
        cache["batchID"] = {}
    job_batchID_filepaths = [
        job_dir / "job_batchID"
        for job_dir in job_dirs
        if job_dir not in cache["batchID"]
    ]

    # Read job batch IDs
    job_batchID_files = asyncio.run(
        read_job_files(
            "job batch IDs",
            job_batchID_filepaths,
            last_n_lines=0,
            filetext_if_not_exist="UNKNOWN",
            filetext_if_error="UNKNOWN/could not read job batch ID",
            concurrent=args.concurrent,
            timeout=args.timeout,
        )
    )

    # Process job batch IDs
    job_batchID_cache = {}
    for job_dir in job_dirs:

        # Get job batch ID
        try:
            job_batchID = cache["batchID"][job_dir]
        except KeyError:
            job_batchID_file = job_dir / "job_batchID"
            job_batchID, _ = job_batchID_files[job_batchID_file]

        # If dynamic batch ID, run command to retrieve it
        if job_batchID.startswith("!"):
            if args.batch_ID_rate == 0:  # pragma: no cover
                job_batchID = "UNKNOWN/not retrieving job batch ID"
            else:
                job_batchID_cmd = job_batchID[1:]
                try:
                    res = subprocess.run(
                        job_batchID_cmd,
                        shell=True,
                        check=True,
                        capture_output=True,
                        text=True,
                        timeout=args.timeout,
                    )
                    job_batchID = res.stdout.strip()
                    if len(job_batchID) == 0:  # pragma: no cover
                        # Job may not exist yet, try again later
                        job_batchID = None
                except subprocess.CalledProcessError:  # pragma: no cover
                    # Job may not exist yet, try again later
                    job_batchID = None
                except subprocess.TimeoutExpired:  # pragma: no cover
                    job_batchID = "UNKNOWN/could not retrieve job batch ID"

                # Rate limit batch ID commands
                time.sleep(1.0 / args.batch_ID_rate)

        # Add job batch ID to temporary cache; if known, add to persistent cache
        if job_batchID is not None:
            job_batchID_cache[job_dir] = job_batchID
            if not job_batchID.startswith("UNKNOWN"):
                cache["batchID"][job_dir] = job_batchID
        else:  # pragma: no cover
            job_batchID_cache[job_dir] = "UNKNOWN/waiting to retrieve job batch ID"

    # Filter jobs by batch system ID
    if args.batch_ID is not None:
        job_dirs = [
            job_dir
            for job_dir in job_dirs
            if job_batchID_cache[job_dir] == args.batch_ID
        ]

    job_stdouterr_lines = {}
    if args.output or args.error:

        # Get which job standard output/error files to read
        job_stdouterr_filepaths = []
        for flag, outerr in ((args.output, "out"), (args.error, "err")):
            if flag:
                job_stdouterr_filepaths.extend(
                    [
                        job_dir / f"job_std{outerr}{outerr_suffix}"
                        for job_dir in job_dirs
                        for outerr_suffix in ("_pre", "", "_post")
                    ]
                )

        # Read job standard output/error files
        job_stdouterr_files = asyncio.run(
            read_job_files(
                "job stdout/err",
                job_stdouterr_filepaths,
                last_n_lines=0 if len(args.grep_regex) > 0 else args.last_n_lines,
                filetext_if_not_exist=None,
                filetext_if_error="ERROR/could not read {filepath}",
                concurrent=args.concurrent,
                timeout=args.timeout,
            )
        )

        # Process job standard output/error files
        job_stdouterr_nlines = defaultdict(int)
        for job_dir in job_dirs:
            for flag, outerr in ((args.output, "out"), (args.error, "err")):
                if flag:

                    # Collect standard output/error lines
                    lines = []
                    for outerr_suffix in ("_pre", "", "_post"):
                        job_stdouterr_file = job_dir / f"job_std{outerr}{outerr_suffix}"
                        job_stdouterr, _ = job_stdouterr_files[job_stdouterr_file]
                        if job_stdouterr is not None and len(job_stdouterr) > 0:
                            lines.extend(job_stdouterr.split("\n"))

                    # Discard standard output/error lines not matching regex
                    for rx in args.grep_regex:
                        lines = [
                            line
                            for line in lines
                            if line.startswith("ERROR/")
                            or re.search(rx, line) is not None
                        ]

                    # Save standard output/error lines
                    job_stdouterr_lines[(job_dir, outerr)] = lines
                    job_stdouterr_nlines[job_dir] += len(lines)

        # Filter jobs by standard output/error
        if args.grep_regex:
            job_dirs = [
                job_dir for job_dir in job_dirs if job_stdouterr_nlines[job_dir] > 0
            ]

    # Read job usage statistics
    job_usage_files = {}
    if args.usage:
        job_usage_filepaths = [job_dir / "job_usage" for job_dir in job_dirs]
        job_usage_files = asyncio.run(
            read_job_files(
                "job usage stats",
                job_usage_filepaths,
                last_n_lines=0,
                filetext_if_not_exist="",
                filetext_if_error="",
                concurrent=args.concurrent,
                timeout=args.timeout,
            )
        )

    if modify_jobs:

        # Update job resources and/or batch system-specific configuration options
        workflows_to_write = set()
        for job_dir in tqdm(
            job_dirs, desc="Updating job states/resources ", disable=None, leave=False
        ):

            # Get job state
            # - Decrement state count, as state may be modified
            job_state = job_state_cache[job_dir]
            job_state_counts[job_state] -= 1

            # Force job to be rerun if requested
            if args.force_rerun and job_state == "SUCCESS":
                job_state = "PENDING"
                workflows_to_write.add(jobs_from_dir[job_dir]["wflowdir"])

            # Do not update successful jobs
            if job_state != "SUCCESS":

                # Iterate over resources
                # - Update job status with changes
                for res_name, res_unit in (
                    ("time", "min"),
                    ("mem", "MB"),
                    ("disk", "MB"),
                ):
                    for prefix in ("set", "add"):
                        res = f"{res_name}_{res_unit}"
                        res_val = getattr(args, f"{prefix}_{res}", 0)
                        if res_val != 0:
                            job = jobs_from_dir[job_dir]["job"]
                            if prefix == "add":
                                job[res] += res_val
                                job_state += f"/{res_name}+={res_val}{res_unit}"
                            else:
                                job[res] = res_val
                                job_state += f"/{res_name}={res_val}{res_unit}"
                            workflows_to_write.add(jobs_from_dir[job_dir]["wflowdir"])

                # Iterate over batch system-specific configuration options
                # - Update job status with changes
                for opt, val in args.add_batchopt:
                    job["batchopt"][opt] = val
                    job_state += f"/{opt}={val}"
                    workflows_to_write.add(jobs_from_dir[job_dir]["wflowdir"])

            # Update state count for (possibly modified) job status
            job_state_counts[job_state] += 1

            # Write updated job status to cache, file
            if job_state_cache[job_dir] != job_state:
                job_state_cache[job_dir] = job_state

                # Only write to file if job status has been updated,
                # to avoid interference with other processes
                job_state_file = job_dir / "job_state"
                write_atomic(job_state, job_state_file)

        for wflowdir in workflows_to_write:

            # Write updated workflows
            workflow_file = wflowdir / "source" / "workflow.json"
            json.dump(
                workflows[workflow_file],
                workflow_file.open("w"),
                default=str,
                sort_keys=True,
            )

            # Remove workflow state to indicate need to re-submit
            workstatefile = wflowdir / "state"
            workstatefile.unlink(missing_ok=True)

    # Order jobs by their arguments
    ordered_job_dirs = sorted(
        [(cache["args_str"][job_dir], job_dir) for job_dir in job_dirs]
    )
    len_n = len(str(len(ordered_job_dirs)))

    if show_jobs:

        # Show individual jobs
        for n, (job_args_str, job_dir) in enumerate(ordered_job_dirs, start=1):
            print("")

            # Create prefix for all output
            prefix = f"{n:0{len_n}d}" + " {:<5}"

            # Show job arguments
            print(prefix.format("ARGS"), job_args_str)

            # Show job state, date it was last modified, and batch system ID
            job_state = job_state_cache[job_dir]
            job_state_str = job_state
            if job_dir in job_state_last_modified_cache:
                job_state_str += job_state_last_modified_cache[job_dir].strftime(
                    " %Y-%m-%d %H:%M:%S"
                )
            if job_state != "PENDING":
                job_state_str += " BATCHID " + job_batchID_cache[job_dir]
            print(prefix.format("STATE"), job_state_str)

            # Show workflows/ directory
            if args.workflows_dir:
                print(prefix.format("WFLOW"), job_workflow_dirs[job_dir])

            # Show job directory
            if args.job_dir:
                print(prefix.format("JOB"), job_dir)

            # Show job resources
            if args.resources:
                job = jobs_from_dir[job_dir]["job"]
                for res_name, res_unit, res_fmt in (
                    ("time", "min", format_time_quantity),
                    ("mem", "MB", format_quantity),
                    ("disk", "MB", format_quantity),
                ):
                    job_res_val = Quantity(job[f"{res_name}_{res_unit}"], res_unit)
                    print(
                        prefix.format("RES"),
                        res_name.upper(),
                        res_fmt(job_res_val),
                    )

            # Show files in job directory
            if args.files:
                for f in sorted(
                    job_dir.iterdir(),
                    key=lambda j: (not j.name.startswith("job_"), j),
                ):
                    f_size = Quantity(f.stat().st_size, "byte")
                    print(
                        prefix.format("FILE"),
                        f,
                        "SIZE",
                        format_quantity(f_size),
                    )

            # Show standard output/error
            for outerr in ("out", "err"):
                if (job_dir, outerr) in job_stdouterr_lines:
                    for line in job_stdouterr_lines[(job_dir, outerr)]:
                        print(prefix.format(outerr.upper()), line)

            # Show job usage statistics
            if args.usage:
                usage_regex = "|".join(args.usage)
                job_usage_file = job_dir / "job_usage"
                job_usage, _ = job_usage_files[job_usage_file]
                for line in job_usage.split("\n"):
                    line = line.strip()
                    if re.search(usage_regex, line, re.IGNORECASE) is not None:
                        print(prefix.format("USAGE"), line)

    print("")

    # Create prefix for summary
    prefix = ("-" * len_n) + " {:<5}"

    # Show counts of job states
    show_job_states = list(job_state_counts.keys())
    if args.state is not None and args.state != "all":
        show_job_states = [
            job_state
            for job_state in show_job_states
            if re.match(args.state, job_state)
        ]
    for job_state in sorted(show_job_states):
        job_state_count = job_state_counts[job_state]
        if job_state_count > 0:
            print(
                prefix.format("STATE"),
                f"{job_state_count:{len_n}d}",
                job_state,
            )

    # Show date
    print(
        prefix.format("DATE"),
        datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    )

    return 0


def cli(*argv: str, workdir: Path = Path.cwd()):
    """Command-line interface: manage jobs."""

    # Build command-line argument parser
    parser = argparse.ArgumentParser(
        prog="manage", description="manage jobs", prefix_chars="-+"
    )
    parser.add_argument(
        "-A",
        "--all",
        dest="state",
        action="store_const",
        const="all",
        help="show all jobs",
    )
    parser.add_argument(
        "-P",
        "--pending",
        dest="state",
        action="store_const",
        const="PENDING",
        help="show only pending jobs",
    )
    parser.add_argument(
        "-R",
        "--running",
        dest="state",
        action="store_const",
        const="RUNNING",
        help="show only running jobs",
    )
    parser.add_argument(
        "-S",
        "--success",
        dest="state",
        action="store_const",
        const="SUCCESS",
        help="show only successful jobs",
    )
    parser.add_argument(
        "-K",
        "--skipped",
        dest="state",
        action="store_const",
        const="SUCCESS/SKIPPED",
        help="show only skipped jobs",
    )
    parser.add_argument(
        "-F",
        "--failed",
        dest="state",
        action="store_const",
        const="FAILED",
        help="show only failed jobs",
    )
    parser.add_argument(
        "-s",
        "--state",
        metavar="REGEX",
        dest="state",
        type=re.compile,
        help="show only jobs matching state REGEX",
    )
    parser.set_defaults(state=None)
    parser.add_argument(
        "-i",
        "--batch-ID",
        metavar="ID",
        type=str,
        default=None,
        help="show only job with the given batch system ID",
    )
    parser.add_argument(
        "-f",
        "--filter",
        metavar="EXPR",
        dest="filter_expr",
        type=str,
        default=None,
        help="evaluate EXPR to filter jobs by their arguments",
    )
    parser.add_argument(
        "-w",
        "--workflows-dir",
        action="store_true",
        help="show the workflows/ directory",
    )
    parser.add_argument(
        "-j", "--job-dir", action="store_true", help="show the job directory"
    )
    parser.add_argument(
        "-r", "--resources", action="store_true", help="show job resources"
    )
    parser.add_argument(
        "-l", "--files", action="store_true", help="show files in job directory"
    )
    parser.add_argument(
        "-o", "--output", action="store_true", help="show standard output"
    )
    parser.add_argument(
        "-e", "--error", action="store_true", help="show standard error"
    )
    parser.add_argument(
        "-g",
        "--grep",
        metavar="REGEX",
        dest="grep_regex",
        type=re.compile,
        action="append",
        default=[],
        help="filter lines of standard output/error through REGEX",
    )
    parser.add_argument(
        "-n",
        "--last",
        metavar="N",
        dest="last_n_lines",
        type=positive_int,
        default=10,
        help="show the last N lines of standard output/error (default: 10)",
    )
    parser.add_argument(
        "-z",
        "--full",
        dest="last_n_lines",
        action="store_const",
        const=0,
        help="show the full standard output/error",
    )
    parser.add_argument(
        "-u",
        "--usage",
        type=str,
        nargs="*",
        help="show matching lines from job usage statistics",
    )
    parser.add_argument(
        "-@",
        "--get-batch-IDs",
        metavar="RATE",
        dest="batch_ID_rate",
        type=int,
        default=0,
        help="retrieve batch IDs at the given rate (per second)",
    )
    resource_args = []
    for c, res_name, res_unit, unit_desc, res_desc in (
        ("T", "time", "min", "time", "wall time"),
        ("M", "mem", "MB", "size", "memory"),
        ("D", "disk", "MB", "size", "temporary disk space"),
    ):
        for p, prefix, verb in (("-", "set", "set"), ("+", "add", "add to")):
            short_arg = f"{p}{c}"
            long_arg = f"{p}{p}{res_name}"
            arg_name = f"{prefix}_{res_name}_{res_unit}"
            parser.add_argument(
                short_arg,
                long_arg,
                metavar=unit_desc.upper(),
                dest=arg_name,
                type=quantity_with_unit(res_unit, unit_desc),
                default=0,
                help=f"{verb} the requested {res_desc} of the selected jobs",
            )
            resource_args.append((long_arg, arg_name))
    parser.add_argument(
        "+B",
        "++batchopt",
        nargs=2,
        metavar=("OPT", "VAL"),
        dest="add_batchopt",
        type=str,
        default=[],
        action="append",
        help="add the specified batch system-specific configuration options to the selected jobs",
    )
    parser.add_argument(
        "--force-rerun", action="store_true", help="force a rerun of the selected jobs"
    )
    parser.add_argument(
        "--concurrent", type=int, default=8, help="limit on concurrent I/O subprocesses"
    )
    parser.add_argument(
        "--timeout",
        type=positive_int,
        default=15,
        help="timeout (in seconds) for subprocesses",
    )
    parser.add_argument(
        "--clear-cache",
        action="store_true",
        help="clear and rebuild cache of job states, etc.",
    )

    # Parse command line
    args = parser.parse_args(argv)

    # Clear cache, if requested
    cache_file = workdir / ".manage-cache"
    if args.clear_cache:
        cache_file.unlink(missing_ok=True)
        return 0

    # Check arguments
    resource_args_used = [
        long_arg for long_arg, arg_name in resource_args if getattr(args, arg_name) != 0
    ]
    args.any_resource_args = len(resource_args_used) > 0
    if args.any_resource_args and (
        args.state is not None and re.fullmatch(args.state, "FAILED") is None
    ):
        LOGGER.critical(
            "argument(s) %s can only be used to update resources of FAILED jobs",
            ", ".join(resource_args_used),
        )
        return 2

    # Load cache
    with DictCache(cache_file) as cache:

        # Run command, pipe output through a pager
        exit_code = 0
        try:
            with subprocess.Popen(
                os.getenv("PAGER", "less -FKRSX"),
                shell=True,
                stdin=subprocess.PIPE,
                text=True,
            ) as proc:
                assert proc.stdin is not None
                with redirect_stdout(proc.stdin):
                    exit_code = manage_jobs(args, workdir, cache)
                    sys.stdout.flush()
                proc.stdin.close()
        except (KeyboardInterrupt, BrokenPipeError):  # pragma: no cover
            proc.terminate()

    # Clear cache, if forcing jobs to be rerun, so that states are refreshed
    if args.force_rerun:
        cache_file.unlink(missing_ok=True)

    return exit_code


if __name__ == "__main__":
    sys.exit(cli(*sys.argv[1:]))
