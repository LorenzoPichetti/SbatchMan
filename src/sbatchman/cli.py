import importlib.metadata
import shutil
import typer
from enum import Enum
from typing import List, Optional
from rich.console import Console
from rich.table import Table
from pathlib import Path

import sbatchman as sbm
from sbatchman.core.status import Status
from sbatchman.schedulers.base import BaseConfig
from sbatchman.config import global_config
from sbatchman.exceptions import ProjectNotInitializedError, SbatchManError
from sbatchman.tui.tui_status import run_tui
from sbatchman.core.campaign import run_campaign
from sbatchman.core.campaign_export import export_campaign_project
from sbatchman.tui.tui_campaign import run_campaign_tui
from sbatchman.parser import print_sqlite_db

console = Console(width=shutil.get_terminal_size().columns)
app = typer.Typer(help="A utility to create, launch, and monitor code experiments.")
configure_app = typer.Typer(help="Create a configuration for a scheduler.")
app.add_typer(configure_app, name="configure")

def _handle_not_initialized():
  """Prints a helpful message when SbatchMan root directory is not found and asks to create it."""
  console.print("[bold yellow]Warning:[/bold yellow] SbatchMan project not initialized in this directory or any parent directory.")
  init_choice = typer.confirm(
    "Would you like to create a project in the current directory?",
    default=True,
  )
  if init_choice:
    try:
      sbm.init_project(Path.cwd())
      console.print("[green]✓[/green] SbatchMan project created successfully. Please re-run your previous command.")
    except SbatchManError as e:
      console.print(f"[bold red]Error:[/bold red] {e}")
      raise typer.Exit(code=1)
  else:
    console.print("Aborted. Please run 'sbatchman init' in your desired project root.")
    raise typer.Exit(code=1)

def _save_config_print(config: BaseConfig):
  console.print(f"✅ Configuration '[bold cyan]{config.name}[/bold cyan]' saved to {config.template_path}")

def _cast_status_list(status_list: List[str]) -> List[Status]:
    casted_status_list: List[Status] = []
    if status_list:
      for s in status_list:
        if s not in Status._value2member_map_:
          possible_values = ", ".join([str(v.value) for v in Status])
          console.print(f"[bold red]Error:[/bold red] Invalid status '{s}'. Possible values are: {possible_values}")
          raise typer.Exit(1)
        else:
          casted_status_list.append(Status(s))
    return casted_status_list

def version_callback(value: bool):
  if not value:
    return
  try:
    sbatchman_version = importlib.metadata.version("sbatchman")
    console.print(f"SbatchMan version: [bold cyan]{sbatchman_version}[/bold cyan]")
  except importlib.metadata.PackageNotFoundError:
    console.print("[bold red]Error:[/bold red] Could not determine the version. Is SbatchMan installed correctly?")
    raise typer.Exit(1)
  raise typer.Exit()

@app.callback()
def main_callback(
    ctx: typer.Context,
    version: Optional[bool] = typer.Option(None, "--version", callback=version_callback, is_eager=True, help="Show the version and exit."),
  ):
  """
  SbatchMan CLI main callback.
  Handles global exceptions.
  """
  try:
    # This is a placeholder for any pre-command logic.
    # The actual command execution happens after this.
    pass
  except SbatchManError as e:
    console.print(f"[bold red]Error:[/bold red] {e}")
    raise typer.Exit(code=1)

@app.command("set-cluster-name")
def set_cluster_name(
  new_cluster_name: str = typer.Argument(..., help="The new name for this machine.")
):
  """
  Sets the machine of the machine (changes the global cluster name used by SbatchMan).
  """
  try:
    global_config.set_cluster_name(new_cluster_name)
    console.print(f"[green]✓[/green] Cluster name changed to '[bold]{new_cluster_name}[/bold]'.")
  except SbatchManError as e:
    console.print(f"[bold red]Error:[/bold red] {e}")
    raise typer.Exit(code=1)

@app.command("set-max-jobs")
def set_max_jobs(
  max_jobs: Optional[int] = typer.Argument(None, help="Maximum number of queued/running jobs. Omit to disable the limit.")
):
  """
  Sets the maximum number of jobs that can be queued/running at once.
  
  When launching jobs, sbatchman will wait if this limit is reached.
  Omit the argument to disable the limit (allow unlimited jobs).
  """
  try:
    global_config.set_max_queued_jobs(max_jobs)
    if max_jobs is None:
      console.print("[green]✓[/green] Max queued jobs limit [bold]disabled[/bold] (unlimited).")
    else:
      console.print(f"[green]✓[/green] Max queued jobs set to [bold]{max_jobs}[/bold].")
  except SbatchManError as e:
    console.print(f"[bold red]Error:[/bold red] {e}")
    raise typer.Exit(code=1)

@app.command("show-settings")
def show_settings():
  """
  Shows the current global settings.
  """
  try:
    cluster_name = global_config.get_cluster_name()
  except:
    cluster_name = "[dim]not set[/dim]"
  
  max_jobs = global_config.get_max_queued_jobs()
  max_jobs_str = str(max_jobs) if max_jobs is not None else "[dim]unlimited[/dim]"
  
  console.print("[bold]Global Settings:[/bold]")
  console.print(f"  Cluster name: {cluster_name}")
  console.print(f"  Max queued jobs: {max_jobs_str}")

@app.command()
def init(
  path: Path = typer.Argument(Path("."), help="The directory where the SbatchMan project folder should be created."),
):
  """Initializes a SbatchMan project and sets up global configuration if needed."""
  try:
    sbm.init_project(path)
    console.print(f"[green]✓[/green] SbatchMan project initialized successfully in {(path / 'SbatchMan').resolve().absolute()}")
  except SbatchManError as e:
    console.print(f"[bold red]Error:[/bold red] {e}")
    raise typer.Exit(code=1)

@configure_app.command("slurm")
def configure_slurm(
  name: str = typer.Option(..., "--name", help="A unique name for this configuration."),
  cluster_name: Optional[str] = typer.Option(None, "--cluster-name", help="The name of the machine where this configuration will be used."),
  partition: Optional[str] = typer.Option(None, help="SLURM partition name."),
  nodes: Optional[str] = typer.Option(None, help="SLURM number of nodes."),
  ntasks: Optional[str] = typer.Option(None, help="SLURM number of tasks."),
  tasks_per_node: Optional[int] = typer.Option(None, help="Number of tasks per node."),
  cpus_per_task: Optional[int] = typer.Option(None, help="Number of CPUs per task."),
  mem: Optional[str] = typer.Option(None, help="Memory requirement (e.g., 16G, 64G)."),
  account: Optional[str] = typer.Option(None, help="SLURM account"),
  time: Optional[str] = typer.Option(None, help="Walltime (e.g., 01-00:00:00)."),
  gpus: Optional[int] = typer.Option(None, help="Number of GPUs."),
  constraint: Optional[str] = typer.Option(None, help="SLURM constraint."),
  nodelist: Optional[List[str]] = typer.Option(None, help="SLURM nodelist."),
  exclude: Optional[List[str]] = typer.Option(None, help="SLURM exclude."),
  qos: Optional[str] = typer.Option(None, help="SLURM quality of service (qos)."),
  exclusive: Optional[bool] = typer.Option(False, help="SLURM exclusive flag. Requests nodes exclusively (may not work on some clusters)."),
  reservation: Optional[str] = typer.Option(None, help="SLURM reservation."),
  env: Optional[List[str]] = typer.Option(None, "--env", help="Environment variables to set (e.g., VAR=value). Can be used multiple times (e.g., --env VAR1=value1 --env VAR2=value2)."),
  overwrite: bool = typer.Option(False, "--overwrite", help="Overwrite current configuration."),
):
  """Creates a SLURM configuration."""
  while True:
    try:
      config = sbm.create_slurm_config(
        name=name, cluster_name=cluster_name,
        partition=partition, nodes=nodes, ntasks=ntasks, tasks_per_node=tasks_per_node, cpus_per_task=cpus_per_task, mem=mem, account=account,
        time=time, gpus=gpus, constraint=constraint, nodelist=nodelist, exclude=exclude, qos=qos, reservation=reservation, exclusive=exclusive,
        env=env, overwrite=overwrite
      )
      _save_config_print(config)
      break
    except ProjectNotInitializedError:
      _handle_not_initialized()
    except SbatchManError as e:
      console.print(f"[bold red]Error:[/bold red] {e}")
      raise typer.Exit(code=1)

@configure_app.command("pbs")
def configure_pbs(
  name: str = typer.Option(..., "--name", help="A unique name for this configuration."),
  cluster_name: Optional[str] = typer.Option(None, "--cluster-name", help="The name of the machine where this configuration will be used."),
  queue: Optional[str] = typer.Option(None, help="PBS queue name."),
  cpus: Optional[int] = typer.Option(None, help="Number of CPUs."),
  mem: Optional[str] = typer.Option(None, help="Memory requirement (e.g., 16gb, 64gb)."),
  walltime: Optional[str] = typer.Option(None, help="Walltime (e.g., 01:00:00)."),
  env: Optional[List[str]] = typer.Option(None, "--env", help="Environment variables to set (e.g., VAR=value). Can be used multiple times (e.g., --env VAR1=value1 --env VAR2=value2)."),
  overwrite: bool = typer.Option(False, "--overwrite", help="Overwrite current configuration."),
):
  """Creates a PBS configuration."""
  while True:
    try:
      config = sbm.create_pbs_config(name=name, cluster_name=cluster_name, queue=queue, cpus=cpus, mem=mem, walltime=walltime, env=env, overwrite=overwrite)
      _save_config_print(config)
      break
    except ProjectNotInitializedError:
      _handle_not_initialized()
    except SbatchManError as e:
      console.print(f"[bold red]Error:[/bold red] {e}")
      raise typer.Exit(code=1)

@configure_app.command("local")
def configure_local(
  name: str = typer.Option(..., "--name", help="A unique name for this configuration."),
  cluster_name: Optional[str] = typer.Option(None, "--cluster-name", help="The name of the machine where this configuration will be used."),
  env: Optional[List[str]] = typer.Option(None, "--env", help="Environment variables to set (e.g., VAR=value). Can be used multiple times (e.g., --env VAR1=value1 --env VAR2=value2)."),
  time: Optional[str] = typer.Option(None, help="Walltime (e.g., 01-00:00:00)."),
  overwrite: bool = typer.Option(False, "--overwrite", help="Overwrite current configuration."),
):
  """Creates a configuration for local execution."""
  while True:
    try:
      config = sbm.create_local_config(name=name, env=env, time=time, cluster_name=cluster_name, overwrite=overwrite)
      _save_config_print(config)
      break
    except ProjectNotInitializedError:
      _handle_not_initialized()
    except SbatchManError as e:
      console.print(f"[bold red]Error:[/bold red] {e}")
      raise typer.Exit(code=1)

@configure_app.callback(invoke_without_command=True)
def configure(
  ctx: typer.Context,
  file: Optional[Path] = typer.Option(
    None,
    "--file",
    "-f",
    exists=True,
    file_okay=True,
    dir_okay=False,
    readable=True,
    help="YAML file with multiple configurations.",
  ),
  overwrite: bool = typer.Option(False, "--overwrite", "-ow", help="Overwrite current configurations when using --file."),
):
  """
  Create or update job configurations.
  You can either specify a scheduler (slurm, pbs, local) or provide a --file.
  """
  if file:
    try:
      for config in sbm.create_configs_from_file(file, overwrite):
        _save_config_print(config)
      console.print(f"✅ Configurations from '[bold cyan]{file.name}[/bold cyan]' loaded successfully.")
    except SbatchManError as e:
      console.print(f"[bold red]Error:[/bold red] {e}")
      raise typer.Exit(1)
  elif ctx.invoked_subcommand is None:
    console.print(ctx.get_help())

@app.command("launch")
def launch(
  file: Optional[Path] = typer.Option(None, "--file", "-f", help="YAML file that describes a batch of experiments."),
  config: Optional[str] = typer.Option(None, "--config", help="Configuration name."),
  cluster: Optional[str] = typer.Option(None, "--cluster", "-c", help="Cluster to use for this launch (overrides the global cluster name)."),
  tag: Optional[List[str]] = typer.Option(None, "--tag", "-t", help="Tag for the experiment. With --file, filters jobs by tag and supports shell-style wildcards (*, ?, [seq]); repeatable. Quote wildcard patterns to prevent shell expansion (e.g. -t 'trial_*')."),
  category: Optional[List[str]] = typer.Option(None, "--category", "-C", help="With --file, filter jobs by category using shell-style wildcards (*, ?, [seq]); repeatable. Quote wildcard patterns to prevent shell expansion (e.g. -C 'sim_*')."),
  command: Optional[str] = typer.Argument(None, help="The executable and its parameters, enclosed in quotes."),
  preprocess: Optional[str] = typer.Option(None, "--preprocess", help="Command to run before the main job (optional)."),
  postprocess: Optional[str] = typer.Option(None, "--postprocess", help="Command to run after the main job (optional)."),
  dry_run: bool = typer.Option(False, "--dry-run", help="If set, will show the list of jobs but will not launch them (warning: won't work for sequential jobs)"),
  force: bool = typer.Option(False, "--force", help="Force submission even if identical jobs already exist."),
  variable: Optional[List[str]] = typer.Option(None, "--variable", "-v", help="Filter jobs by variable (e.g. -v model=gpt4). Repeat a variable to allow multiple values; different variables are combined (AND). Jobs without a filtered variable are kept. Only applicable with --file."),
  ignore_archived: bool = typer.Option(False, "--ignore-archived", "-ia", help="If True, do not check for duplicates in jobs archives."),
  ignore_conf_in_dup_check: bool = typer.Option(False, "--ignore-conf-in-dup-check", "-ic", help="If True, jobs with the same tag are considered duplicates even if they use different configs."),
  ignore_commands_in_dup_check: bool = typer.Option(True, "--ignore-commands-in-dup-check", "-icomm", help="By default, duplicate checks ignore command, preprocess, and postprocess. Use --compare-commands-in-dup-check to include them."),
  compare_commands_in_dup_check: bool = typer.Option(False, "--compare-commands-in-dup-check", help="Include command, preprocess, and postprocess in duplicate checks."),
):
  """
  Launches an experiment (or a batch of experiments) using a predefined configuration.
  Before submitting each job, a duplicate check is performed. By default, it is based on cluster, config, and tag; command, preprocess, and postprocess are ignored. Use --compare-commands-in-dup-check to include them.
  """

  try:
    # Parse variable into a dict
    filter_variables_dict = {}
    if variable:
      for var in variable:
        if "=" not in var:
          console.print(f"[bold red]Invalid variable format: {var}. Must be key=value[/bold red]")
          raise typer.Exit(1)
        key, value = var.split("=", 1)
        filter_variables_dict.setdefault(key, []).append(value)

    # Call the API/launcher
    if file:
      jobs = sbm.launch_jobs_from_file(
        file,
        cluster_name=cluster,
        force=force,
        dry_run=dry_run,
        filter_tags=tag,
        filter_categories=category,
        filter_variables=filter_variables_dict if filter_variables_dict else None,
        ignore_archived=ignore_archived,
        ignore_conf_in_dup_check=ignore_conf_in_dup_check,
        ignore_commands_in_dup_check=(
          ignore_commands_in_dup_check and not compare_commands_in_dup_check
        ),
      )
      failed_sub_jobs_count = len([1 for j in jobs if j.status == Status.FAILED_SUBMISSION.value])
      ok_jobs_count = len(jobs) - failed_sub_jobs_count
      console.print(f"✅ Submitted successfully {ok_jobs_count} jobs.")
      if failed_sub_jobs_count > 0:
        console.print(f"❌ Failed to submit {failed_sub_jobs_count} jobs (you can find the errors in the jobs stderr file, from `sbatchman status`).")
    elif config and command:
        actual_tag = tag[0] if tag else "default"
        job = sbm.launch_job(
          config_name=config,
          cluster_name=cluster,
          command=command,
          tag=actual_tag,
          preprocess=preprocess,
          postprocess=postprocess,
          force=force,
          dry_run=dry_run,
          ignore_archived=ignore_archived,
          ignore_conf_in_dup_check=ignore_conf_in_dup_check,
          ignore_commands_in_dup_check=(
            ignore_commands_in_dup_check and not compare_commands_in_dup_check
          ),
        )
        console.print(f"✅ Experiment for config '[bold cyan]{config}[/bold cyan]' submitted successfully.")
        console.print(f"   ┣━ Job ID: {job.job_id}")
        console.print(f"   ┗━ Exp. Dir: {job.exp_dir}")
    else:
      console.print(f"[bold red]You must provide exactly on of: --jobs_file or (--config_name and --command)[/bold red]")
      raise typer.Exit(1)
  except SbatchManError as e:
    console.print(f"[bold red]Error:[/bold red] {e}")
    raise typer.Exit(1)
  
  if dry_run:
    console.print(f"[bold yellow]This was a dry-run. No job has run.[/bold yellow]")

@app.command("status")
def status(
  experiments_dir: Optional[Path] = typer.Argument(None, help="Path to the experiments directory to monitor. Defaults to auto-detected SbatchMan/experiments.", exists=True, file_okay=False, dir_okay=True, readable=True),
  columns: Optional[List[str]] = typer.Option(None, "--columns", "-c", help="Columns to display (e.g., time,config,tag,id,status,command). Can be used multiple times, example: -c id -c tag)."),
):
  """Shows the status of all experiments in an interactive TUI."""
  try:
    run_tui(experiments_dir=experiments_dir, columns=columns)
  except SbatchManError as e:
    console.print(f"[bold red]Error:[/bold red] {e}")
    raise typer.Exit(1)

@app.command("archive")
def archive(
    archive_name: str = typer.Argument(..., help="The name of the archive to create."),
    overwrite: bool = typer.Option(False, "--overwrite", "-ow", help="Overwrite existing archive with the same name."),
    cluster_name: Optional[str] = typer.Option(None, "--cluster-name", help="Archive jobs from this cluster."),
    config_name: Optional[str] = typer.Option(None, "--config", help="Archive jobs with this configuration name."),
    tag: Optional[str] = typer.Option(None, "--tag", help="Archive jobs with this tag."),
    status_list: Optional[List[str]] = typer.Option(None, "--status", "-s", help="Filter jobs by status. Can be used multiple times (e.g., --status FAILED --status TIMEOUT)."),
):
  """Archives jobs, moving them from the active experiments directory to an archive location."""
  try:
    casted_status_list: Optional[List[Status]] = None
    if status_list is not None:
      casted_status_list = _cast_status_list(status_list)
        
    archived_count = sbm.archive_jobs(
      archive_name=archive_name,
      overwrite=overwrite,
      cluster_name=cluster_name,
      config_name=config_name,
      tag=tag,
      status=casted_status_list,
    )
    if len(archived_count):
      console.print(f"[green]✓[/green] Successfully archived {len(archived_count)} jobs.")
    else:
      console.print(f"[yellow]No jobs to archive[/yellow]")
  except ProjectNotInitializedError:
    _handle_not_initialized()
  except SbatchManError as e:
    console.print(f"[bold red]Error:[/bold red] {e}")
    raise typer.Exit(1)

@app.command("delete-jobs")
def delete_jobs(
  cluster_name: Optional[str] = typer.Option(None, "--cluster-name", help="Delete jobs from this cluster."),
  config_name: Optional[str] = typer.Option(None, "--config", help="Delete jobs with this configuration name."),
  tag: Optional[str] = typer.Option(None, "--tag", help="Delete jobs with this tag."),
  archive_name: Optional[str] = typer.Option(None, "--archive", help="Delete jobs from this archive."),
  archived: bool = typer.Option(False, "--archived", "-a", help="Delete only archived jobs."), 
  not_archived: bool = typer.Option(False, "--not-archived", "-na", help="Delete only active jobs (the default target)."),
  all: bool = typer.Option(False, "--all", help="Delete jobs from both active and archive directories."),
  yes: bool = typer.Option(False, "--yes", "-y", help="Skip the confirmation prompt."),
  status_list: Optional[List[str]] = typer.Option(None, "--status", "-s", help="Filter jobs by status. Can be used multiple times (e.g., --status FAILED --status TIMEOUT)."),
  variable_list: Optional[List[str]] = typer.Option(None, "--variable", "-v", help="Filter jobs by variable value (e.g. perm=rabbit)."),
):
  """Deletes jobs matching the specified criteria."""

  if all:
    archived = True
    not_archived = True
  elif archive_name and not archived:
    # Naming an archive implies an archived target; don't let the active-only
    # default broaden this into deleting every active job.
    archived = True
    not_archived = False

  if not archived and not not_archived:
    not_archived = True
  
  try:
    casted_status_list: Optional[List[Status]] = None
    if status_list is not None:
      casted_status_list = _cast_status_list(status_list)
    
    variables_dict = {}
    if variable_list:
      for var in variable_list:
        if "=" not in var:
             console.print(f"[bold red]Invalid variable format: {var}. Must be key=value[/bold red]")
             raise typer.Exit(1)
        key, value = var.split("=", 1)
        variables_dict[key] = value
        
    jobs_to_delete = sbm.jobs_list(
      cluster_name=cluster_name,
      config_name=config_name,
      tag=tag,
      archive_name=archive_name,
      from_active=not_archived,
      from_archived=archived,
      update_jobs=False,
      status=casted_status_list,
      variables=variables_dict if variables_dict else None,
    )

    if not jobs_to_delete:
      console.print("[yellow]No jobs to delete[/yellow]")
      return

    preview_limit = 20
    preview_jobs = jobs_to_delete[:preview_limit]
    preview = Table(title=f"Jobs to delete (sample of {len(jobs_to_delete)})")
    for column in ("Cluster", "Config", "Tag", "Job ID", "Status", "Archive", "Experiment"):
      preview.add_column(column)
    for job in preview_jobs:
      preview.add_row(
        str(job.cluster_name), str(job.config_name), str(job.tag), str(job.job_id),
        str(job.status), job.archive_name or "—", str(job.exp_dir),
      )
    console.print(preview)

    status_counts = {}
    for job in jobs_to_delete:
      status_counts[job.status] = status_counts.get(job.status, 0) + 1
    status_summary = ", ".join(
      f"{status}: {count}" for status, count in sorted(status_counts.items())
    )
    active_count = sum(1 for job in jobs_to_delete if not job.archive_name)
    archived_count = len(jobs_to_delete) - active_count
    console.print(
      f"Summary: {len(jobs_to_delete)} jobs total "
      f"({active_count} active, {archived_count} archived). "
      f"Statuses: {status_summary}."
    )
    if len(jobs_to_delete) > len(preview_jobs):
      console.print(f"Showing {len(preview_jobs)} of {len(jobs_to_delete)} jobs.")

    if not yes and not typer.confirm(f"Permanently delete these {len(jobs_to_delete)} jobs?", default=False):
      console.print("[yellow]Deletion cancelled[/yellow]")
      return

    deleted_count = sbm.delete_jobs(
      cluster_name=cluster_name,
      config_name=config_name,
      tag=tag,
      archive_name=archive_name,
      archived=archived,
      not_archived=not_archived,
      status=casted_status_list,
      variables=variables_dict if variables_dict else None,
    )
    if deleted_count:
      console.print(f"✅ Successfully deleted {deleted_count} jobs.")
    else:
      console.print(f"[yellow]No jobs to delete[/yellow]")
  except ProjectNotInitializedError:
    _handle_not_initialized()
  except SbatchManError as e:
    console.print(f"[bold red]Error:[/bold red] {e}")
    raise typer.Exit(1)

@app.command("update-jobs-status")
def update_jobs_status(
):
  """Updates the status of all jobs in the experiments directory."""
  try:
    updated_count = sbm.update_jobs_status()
    console.print(f"✅ Successfully updated status for {updated_count} jobs.")
  except ProjectNotInitializedError:
    _handle_not_initialized()
  except SbatchManError as e:
    console.print(f"[bold red]Error:[/bold red] {e}")
    raise typer.Exit(1)
  

@app.command("campaign-tui")
def show_campaign_tui():
  """
  Runs a Terminal User Interface (TUI) to monitor and manage campaigns.
  """
  run_campaign_tui()

  
@app.command("campaign")
def campaign(
  file: Path = typer.Argument(..., help="The campaign YAML file."),  
  results_dir: Path = typer.Option(Path("./campaign_results"), "--results-dir", "-r", help="Root for campaign journals."),
  clusters: List[str] = typer.Option([], "--clusters", "-c", help="Run the campaign using multiple cluster names."),
  verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output with all commands executed."),
  dry_run: bool = typer.Option(False, "--dry-run", help="Print what would be done without actually running commands."),
  applications: List[str] = typer.Option([], "--application", "-a", help="Run only these application names; repeat the option to select several."),
  steps: List[str] = typer.Option([], "--step", help="Run only these step names; repeat the option to select several."),
):
  run_campaign(config_file=file, results_dir=results_dir, clusters=clusters, verbose=verbose, dry_run=dry_run, applications=applications, steps=steps)


@app.command("export-campaign")
def export_campaign(
  log_file: Path = typer.Argument(..., help="Campaign journal JSON file."),
  output: Optional[Path] = typer.Option(None, "--output", "-o", help="Output tar.gz path (defaults beside the journal)."),
):
  """Export a campaign journal and all recorded application SbatchMan projects."""
  try:
    archive_path = export_campaign_project(log_file, output)
    console.print(f"[green]✓[/green] Exported campaign project to [cyan]{archive_path}[/cyan]")
  except (OSError, ValueError) as e:
    console.print(f"[bold red]Error:[/bold red] {e}")
    raise typer.Exit(1)



class TransferBackend(str, Enum):
    rsync = "rsync"
    sftp  = "sftp"
 

@app.command("fetch")
def fetch(
    clusters: List[str] = typer.Option(
        None,
        "--clusters", "-c",
        help=(
            "Cluster name(s) to pull from. "
            "Can be repeated: -c cluster1 -c cluster2. "
            "Default: all clusters."
        ),
    ),
    aliases: List[str] = typer.Option(
        None,
        "--aliases", "-a",
        help=(
            "fetch_dirs alias(es) to pull. "
            "Can be repeated: -a results -a logs. "
            "Default: all fetch_dirs."
        ),
    ),
    backend: TransferBackend = typer.Option(
        "rsync",
        "--backend", "-b",
        help="Transfer backend: rsync (default) or sftp.",
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run", "-n",
        help=(
            "Simulate the transfer without copying any files "
            "(rsync backend only; sftp ignores this flag)."
        ),
    ),
) -> None:
    """Pull remote fetch_dirs into their configured local destinations."""
    import sbatchman.remote.fetch as fe
    fe.fetch_remotes(
        clusters=clusters or None,
        aliases=aliases or None,
        backend=backend.value,
        dry_run=dry_run,
    )
 
@app.command("sync")
def sync(
    clusters: List[str] = typer.Option(
        None,
        "--clusters", "-c",
        help=(
            "Cluster name(s) to push to. "
            "Can be repeated: -c cluster1 -c cluster2. "
            "Default: all clusters."
        ),
    ),
    aliases: List[str] = typer.Option(
        None,
        "--aliases", "-a",
        help=(
            "sync_dir alias(es) to push. "
            "Can be repeated: -a app1 -a app2. "
            "Default: all aliases."
        ),
    ),
    backend: TransferBackend = typer.Option(
        "rsync",
        "--backend", "-b",
        help="Transfer backend: rsync (default) or sftp.",
    ),
    extra_excludes: List[str] = typer.Option(
        None,
        "--exclude", "-e",
        help=(
            "Extra names to exclude (merged on top of config excludes). "
            "Can be repeated: -e dir1 -e file2."
        ),
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run", "-n",
        help=(
            "Simulate the transfer without uploading any files "
            "(rsync backend only; sftp ignores this flag)."
        ),
    ),
) -> None:
    """Push local sync_dirs to their configured remote destinations."""
    import sbatchman.remote.sync as sy
    sy.sync_remotes(
        clusters=clusters or None,
        aliases=aliases or None,
        backend=backend.value,
        extra_excludes=extra_excludes or None,
        dry_run=dry_run,
    )
 

@app.command("remotes-config")
def config_cmd():
  from sbatchman.tui.tui_remote import run_remotes_config_tui
  run_remotes_config_tui()


@app.command("visualize")
def visualize(
  parser: Path = typer.Option(
    "./parser.py",
    "--parser", "-p",
    help=(
      """
API-compliant Python script to parse jobs.


Parser API contract\n
--------------------\n
The parser script must define:

def parse(job: sbm.Job) -> dict | None:\n
  ...

`parse` should return either:\n
  - None / {} if the job produced no rows, or\n
  - a dict mapping table_name -> row(s), where each value is either\n
      - a single row: a dict of {column_name: value}, or\n
      - multiple rows: a list of such dicts.\n

Example\n
-------\n
def parse(job: sbm.Job) -> dict:\n
    return {\n
        "jobs": {"id": job.id, "status": job.status},\n
        "job_tags": [{"job_id": job.id, "tag": t} for t in job.tags],\n
    }\n
The parser may also define STATIC_DATA as a table_name -> data dictionary,\n
or as a zero-argument function returning that dictionary. Each table value\n
may be one row dict, a list of row dicts, CSV text with a header, or a path\n
to a CSV file. These rows are loaded into the same tables as parse(job) rows.\n
      """
    ),
  ),
  crab: bool = typer.Option(
    False,
    "--crab",
    help="Parse CRAB experiment directories using the configured wrapper parsers.",
  ),
  presets: Path = typer.Option(
    "plots.json",
    "--presets",
    help="web UI pre-defined plots workspace."
  ),
  csv_files: bool = typer.Option(
    False,
    "--csv-files", "-csv",
    help="Store parsed tables as CSV files in a directory instead of SQLite (default).",
  ),
  data_source: Optional[Path] = typer.Option(
    None,
    "--data-source", "-i",
    exists=True,
    file_okay=True,
    dir_okay=True,
    readable=True,
    help="Use an existing SQLite database or directory of CSV tables instead of running the parser.",
  ),
  describe: Optional[Path] = typer.Option(
    None,
    "--describe", "-d",
    help="Describe a SQLite database or directory of CSV tables without starting the web UI."
  ),
  verbose: bool = typer.Option(False, "--verbose", "-v", help="Show all rows when describing a database."),
  debug: bool = typer.Option(False, "--debug", help="Print webapp server error stack traces."),
) -> None:
  """Inspect a database or launch the interactive plot builder."""
  if describe:
    if not describe.exists():
      console.print(f"[bold red]Could not find database:[/bold red] {describe.resolve()}")
      raise typer.Exit(1)
    if describe.is_dir() and not any(describe.glob("*.csv")):
      console.print(f"[bold red]CSV directory contains no .csv files:[/bold red] {describe.resolve()}")
      raise typer.Exit(1)
    if not describe.is_dir() and not describe.is_file():
      console.print(f"[bold red]Database path is not a file or directory:[/bold red] {describe.resolve()}")
      raise typer.Exit(1)

    if describe.is_dir():
      from sbatchman.visualize.utils import db
      db.load_databases([describe])
      name = db.only_db_name()
      tables = db.get_all_tables_as_dataframes(name)
      if not tables:
        console.print(f"No tables found in {describe}")
      for table_name, frame in tables.items():
        console.print(f"[bold]{table_name}[/bold] ({len(frame)} rows)")
        console.print(frame.to_string(index=False) if verbose else frame.head(5).to_string(index=False))
    else:
      print_sqlite_db(db_path=describe, verbose=verbose)
    return

  if data_source:
    data_source = data_source.expanduser().resolve()
    if data_source.is_dir() and not any(data_source.glob("*.csv")):
      console.print(f"[bold red]CSV directory contains no .csv files:[/bold red] {data_source}")
      raise typer.Exit(1)
    if data_source.is_file() and data_source.suffix.lower() == ".csv":
      console.print("[bold red]Expected a SQLite database file or a directory of CSV tables.[/bold red]")
      raise typer.Exit(1)
  else:
    parser = parser.expanduser().resolve()
    if not crab and not parser.is_file():
      console.print(f"[bold yellow]Warning:[/bold yellow] Parser script not found: {parser}")
      raise typer.Exit(1)

  from sbatchman.visualize.handler import launch_visualize_web_server
  launch_visualize_web_server(
    parser, presets.expanduser().resolve(), csv_files=csv_files,
    data_source=data_source, crab=crab, debug=debug,
  )


if __name__ == "__main__":
  app()
